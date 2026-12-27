(* Httpc_eio against Httpd_eio, with Eio's simulated clock and sockets in
   memory: for each seed, requests at any time, some cancelled, some under
   [Eio.Cancel.protect], some with a timeout, and the end of the client and of
   the server in all the ways that Eio and the drivers offer: the switch is
   cancelled or ends, or [close] or [drain] is called.

   What must hold:

   - a request that is not cancelled, whose server goes on, gets the response of
     its handler, even if it is protected and the client's switch is cancelled;
   - [Cancelled] comes out only of what is cancelled, at once;
   - a protected handler goes on to its end, and the others are cancelled only
     once the server stops;
   - a request that has a handler when the server is drained gets its response;
   - each switch ends, within the few seconds that the last messages may take
     once its fibers have ended;
   - each stream given as a body is released, once;
   - no socket is left open.

   Eio's simulated loop also finds what waits for nothing: it raises
   [Deadlock_detected].

   [test_eio_random.exe SEED] runs one seed and prints what happens;
   [test_eio_random.exe FROM TO] runs many. *)

open Httpc_test_support
module C = Httpc.Client

exception Stop
exception On_purpose

let verbose = ref false
let time () = !Mtime_clock.now ()

let trace fmt =
  Printf.ksprintf
    (fun s -> if !verbose then Printf.printf "%8.3f %s\n%!" (time ()) s)
    fmt

let violations : string list ref = ref []

let violation fmt =
  Printf.ksprintf
    (fun s ->
      trace "VIOLATION: %s" s;
      violations := s :: !violations)
    fmt

(* {1 Sockets} *)

(* One way of a connection. *)
type half = {
  data : Buffer.t;
  mutable eof : bool;  (** the writer has ended it *)
  mutable gone : bool;  (** the reader has closed it *)
  changed : Eio.Condition.t;
}

let capacity = ref 65536
let opened = ref 0

(* Those of the client. *)
let client_opened = ref 0

(* What a call to the system does to the other fibers: they may run. *)
let disturb = ref (fun () -> ())

module Socket = struct
  type tag = [ `Generic ]

  type t = {
    input : half;
    output : half;
    mutable shut : bool;  (** its reads end *)
    mutable closed : bool;
    of_client : bool;
  }

  let read_methods = []

  (* As Eio's own sockets. A fiber may use one that its switch has closed, just
     before it is itself cancelled. *)
  let check t = if t.closed then invalid_arg "the socket is closed"

  let single_read t dst =
    check t;
    !disturb ();
    let rec loop () =
      let had = Buffer.length t.input.data in
      if t.shut || t.closed then raise End_of_file
      else if had > 0 then (
        let n = min (Cstruct.length dst) had in
        Cstruct.blit_from_string (Buffer.sub t.input.data 0 n) 0 dst 0 n;
        let rest = Buffer.sub t.input.data n (had - n) in
        Buffer.clear t.input.data;
        Buffer.add_string t.input.data rest;
        Eio.Condition.broadcast t.input.changed;
        n)
      else if t.input.eof then raise End_of_file
      else (
        Eio.Condition.await_no_mutex t.input.changed;
        loop ())
    in
    loop ()

  let single_write t bufs =
    check t;
    !disturb ();
    let data = Cstruct.to_string (Cstruct.concat bufs) in
    let rec loop () =
      if t.output.eof || t.output.gone then
        raise (Eio.Net.err (Connection_reset Eio_mock.Simulated_failure));
      let space = !capacity - Buffer.length t.output.data in
      if data = "" then 0
      else if space > 0 then (
        let n = min space (String.length data) in
        Buffer.add_substring t.output.data data 0 n;
        Eio.Condition.broadcast t.output.changed;
        n)
      else (
        Eio.Condition.await_no_mutex t.output.changed;
        loop ())
    in
    loop ()

  let copy t ~src = Eio.Flow.Pi.simple_copy ~single_write t ~src

  let shutdown t how =
    if how <> `Receive then (
      t.output.eof <- true;
      Eio.Condition.broadcast t.output.changed);
    if how <> `Send then (
      t.shut <- true;
      Eio.Condition.broadcast t.input.changed)

  let close t =
    if not t.closed then (
      t.closed <- true;
      decr opened;
      if t.of_client then decr client_opened;
      t.output.eof <- true;
      t.input.gone <- true;
      Eio.Condition.broadcast t.output.changed;
      Eio.Condition.broadcast t.input.changed)

  let setsockopt _ _ _ = ()
  let getsockopt _ _ = failwith "getsockopt"
end

let socket_handler = Eio.Net.Pi.stream_socket (module Socket)

let pair () =
  let half () =
    {
      data = Buffer.create 100;
      eof = false;
      gone = false;
      changed = Eio.Condition.create ();
    }
  in
  let a = half () and b = half () in
  let socket ~of_client input output =
    incr opened;
    if of_client then incr client_opened;
    { Socket.input; output; shut = false; closed = false; of_client }
  in
  (socket ~of_client:true a b, socket ~of_client:false b a)

let flow s : [ `Generic ] Eio.Net.stream_socket_ty Eio.Resource.t =
  Eio.Resource.T (s, socket_handler)

let address = `Tcp (Eio.Net.Ipaddr.V4.loopback, 80)

module Listener = struct
  type tag = [ `Generic ]

  type t = {
    queue : Socket.t Queue.t;
    arrived : Eio.Condition.t;
    mutable closed : bool;
  }

  let rec accept t ~sw =
    match Queue.take_opt t.queue with
    | Some s ->
        Eio.Switch.on_release sw (fun () -> Socket.close s);
        (flow s, address)
    | None ->
        Eio.Condition.await_no_mutex t.arrived;
        accept t ~sw

  let close t =
    if not t.closed then (
      t.closed <- true;
      Queue.iter Socket.close t.queue)

  let listening_addr _ = address
  let setsockopt _ _ _ = ()
  let getsockopt _ _ = failwith "getsockopt"
end

let listener_handler = Eio.Net.Pi.listening_socket (module Listener)

(* {1 A run} *)

let server_tls =
  lazy
    (Result.get_ok
       (Tls.Config.server
          ~certificates:(`Single ([ Certs.cert ], Certs.key))
          ()))

let authenticator =
  X509.Authenticator.chain_of_trust
    ~time:(fun () -> Some (Ptime_clock.now ()))
    [ Certs.ca ]

let bytes ~id len =
  String.init len (fun i ->
      Char.chr (((id * 31) + (i / 7 * (i / 100))) land 255))

type how =
  | Plain
  | Cancel of float  (** cancelled then *)
  | Within of float  (** a time limit *)
  | Protected

type answer =
  | Echo
  | Pieces of int  (** a stream of that many pieces *)
  | Raise
  | Never

type plan = {
  id : int;
  at : float;
  how : how;
  sent : int;
  slow : float;  (** the delay before each piece of a body *)
  answer : answer;
  late : float;
  handler_protected : bool;
  whole : bool;  (** read with [request], or piece by piece *)
}

type stop = Fail | Close | Drain

let stop_name = function
  | Fail -> "its switch is cancelled"
  | Close -> "close"
  | Drain -> "drain"

let run_plans rng (env : Eio_mock.Backend.stdenv) =
  let int n = Random.State.int rng n in
  let grid = Random.State.bool rng in
  (* Often a multiple of 0.1 s, so that what competes, such as a response and a
     cancellation, comes at the same time. *)
  let float d =
    let t = Random.State.float rng d in
    if grid then Float.round (t *. 10.) /. 10. else t
  in
  let chance p = Random.State.float rng 1. < p in
  let pick l = List.nth l (int (List.length l)) in
  let clock = (env#clock :> float Eio.Time.clock_ty Eio.Resource.t) in
  let sleep d = if d > 0. then Eio.Time.sleep clock d in
  let tls = chance 0.3 and h2 = chance 0.5 in
  let calm = chance (if grid then 0.8 else 0.3) in
  (disturb :=
     fun () ->
       if not calm then
         match int 8 with
         | 0 -> sleep 0.001
         | 1 | 2 -> Eio.Fiber.yield ()
         | _ -> ());
  capacity := pick [ 100; 5000; 65536 ];
  opened := 0;
  client_opened := 0;
  let protocols =
    match (tls, h2) with
    | false, true -> [ `Http2_cleartext ]
    | true, true -> [ `Http1; `Http2 ]
    | _, false -> [ `Http1 ]
  in
  trace "TLS: %b, HTTP/2: %b, sockets of %d bytes" tls h2 !capacity;
  let plan id =
    let answer =
      match int 8 with
      | 0 -> Never
      | 1 -> Raise
      | 2 | 3 | 4 -> Pieces (int 10)
      | _ -> Echo
    in
    {
      id;
      at = pick [ 0.; float 3. ];
      how =
        (match (int 6, answer) with
        | (0 | 1 | 2), Never | 0, _ -> Cancel (float 1.5)
        | _, Never | 1, _ -> Within (0.01 +. float 1.5)
        | 2, _ -> Protected
        | _ -> Plain);
      sent = pick [ 0; 0; int 2000; int (!capacity * 4) ];
      slow = pick [ 0.; 0.; float 0.3 ];
      answer;
      late = pick [ 0.; float 1. ];
      handler_protected = chance 0.3 && answer <> Never;
      whole = chance 0.5;
    }
  in
  let plans = List.init (1 + int 8) plan in
  (* Which streams were released, and how many times. *)
  let streams = ref [] in
  let pieces ~what ~slow l =
    let n = ref 0 in
    streams := (what, n) :: !streams;
    let left = ref l in
    let next () =
      match !left with
      | [] -> None
      | x :: rest ->
          sleep slow;
          left := rest;
          Some x
    in
    (next, fun () -> incr n)
  in
  (* When the server stops, and when the last fiber of each switch ended. *)
  let server_stop = ref None and server_last = ref 0. in
  let client_stop = ref None and client_last = ref 0. in
  let server_failed () =
    match !server_stop with Some (Fail, _) -> true | _ -> false
  in
  let handling = Hashtbl.create 10 and ended = Hashtbl.create 10 in
  let protected_handlers = ref 0 in
  let handler (req : Httpd_eio.request) =
    let id =
      int_of_string (String.sub req.target 1 (String.length req.target - 1))
    in
    let p = List.nth plans id in
    trace "request %d: handler%s" id
      (if p.handler_protected then ", protected" else "");
    if !server_stop = None then Hashtbl.replace handling id ();
    let cancelled = function
      | Eio.Cancel.Cancelled _ as e ->
          if p.handler_protected then
            violation "request %d: a protected handler is cancelled" id
          else if !server_stop = None then
            violation "request %d: the handler is cancelled" id;
          raise e
      | e -> raise e
    in
    let answer () =
      sleep p.late;
      match p.answer with
      | Never ->
          sleep 10_000.;
          assert false
      | Raise -> raise On_purpose
      | Echo -> (
          match Httpd_eio.Body.to_string ~max:max_int req.body with
          | Ok s ->
              if s <> bytes ~id p.sent then
                violation "request %d: the body that the handler reads" id;
              Httpd_eio.response 200 (String s)
          | Error e ->
              if
                p.handler_protected
                && (not (Hashtbl.mem ended id))
                && !client_stop = None
                &&
                match !server_stop with
                | Some ((Close | Drain), _) -> false
                | _ -> true
              then
                violation "request %d: a protected handler cannot read it: %s"
                  id
                  (Httpd.Server.error_to_string e);
              Httpd_eio.response 400 Empty)
      | Pieces n ->
          let next, release =
            pieces
              ~what:(Printf.sprintf "response %d" id)
              ~slow:p.slow
              (List.init n (fun i -> bytes ~id (1 + (i * 300))))
          in
          let next () =
            let next () = try next () with e -> cancelled e in
            if p.handler_protected then (
              let r = Eio.Cancel.protect next in
              server_last := time ();
              r)
            else next ()
          in
          Httpd_eio.response 200 (Httpd_eio.stream ~release next)
    in
    if p.handler_protected then (
      incr protected_handlers;
      Fun.protect
        ~finally:(fun () ->
          decr protected_handlers;
          server_last := time ())
        (fun () ->
          Eio.Cancel.protect (fun () -> try answer () with e -> cancelled e)))
    else try answer () with e -> cancelled e
  in
  let expected p =
    match p.answer with
    | Echo -> bytes ~id:p.id p.sent
    | Pieces n ->
        String.concat "" (List.init n (fun i -> bytes ~id:p.id (1 + (i * 300))))
    | Raise | Never -> ""
  in
  let listener =
    {
      Listener.queue = Queue.create ();
      arrived = Eio.Condition.create ();
      closed = false;
    }
  in
  let connect () =
    sleep (pick [ 0.; (if calm then 0. else 0.001); float 0.2 ]);
    if listener.closed then
      raise
        (Eio.Net.err (Connection_failure (Refused Eio_mock.Simulated_failure)));
    let c, s = pair () in
    Queue.push s listener.queue;
    Eio.Condition.broadcast listener.arrived;
    flow c
  in
  let net = Eio_mock.Net.make "net" in
  Eio_mock.Net.on_connect net (List.init 1000 (fun _ -> `Run connect));
  let server = ref None and client = ref None in
  let stop_server how =
    if !server_stop = None then (
      trace "the server: %s" (stop_name how);
      server_stop := Some (how, time ());
      server_last := Float.max !server_last (time ());
      let server, sw = Option.get !server in
      match how with
      | Fail -> Eio.Switch.fail sw Stop
      | Close -> Httpd_eio.close server
      | Drain -> Httpd_eio.drain ~timeout:20. server)
  in
  let serve () =
    (match
       Eio.Switch.run (fun sw ->
           let s =
             Httpd_eio.create ~sw ~clock
               ?tls:(if tls then Some (Lazy.force server_tls) else None)
               ~on_error:(fun _ e _ ->
                 match e with
                 | On_purpose -> ()
                 | e -> violation "on_error: %s" (Printexc.to_string e))
               handler
           in
           server := Some (s, sw);
           Fun.protect
             ~finally:(fun () -> Listener.close listener)
             (fun () ->
               Httpd_eio.listen s (Eio.Resource.T (listener, listener_handler)));
           if !server_stop = None then violation "listen returns")
     with
    | () -> if server_failed () then violation "the server's switch returns"
    | exception Stop when server_failed () -> ()
    | exception e -> violation "the server's switch: %s" (Printexc.to_string e));
    trace "the server's switch has ended";
    if !protected_handlers > 0 then
      violation "the server's switch ends before a protected handler";
    let s, _ = Option.get !server in
    if Httpd_eio.connections s > 0 then
      violation "%d connections of the server left" (Httpd_eio.connections s);
    match !server_stop with
    | Some (how, _)
      when time () -. !server_last > if how = Drain then 25. else 5. ->
        violation "the server's switch ends %.1f s later"
          (time () -. !server_last)
    | _ -> ()
  in
  let send c p =
    let base = if tls then "https://127.0.0.1/" else "http://127.0.0.1/" in
    let sent = bytes ~id:p.id p.sent in
    let body : Httpc_eio.body =
      if p.sent = 0 then Empty
      else if p.slow = 0. then String sent
      else
        let n = p.sent / 2 in
        let next, release =
          pieces
            ~what:(Printf.sprintf "request %d" p.id)
            ~slow:p.slow
            [ String.sub sent 0 n; String.sub sent n (p.sent - n) ]
        in
        Httpc_eio.stream ~release next
    in
    let total_timeout = match p.how with Within d -> Some d | _ -> None in
    let url = base ^ string_of_int p.id in
    let meth = if p.sent = 0 then `GET else `POST in
    if p.whole then
      Result.map
        (fun (r : string Httpc_eio.response_of) -> (r.status, r.body))
        (Httpc_eio.request c ?total_timeout ~body meth url)
    else
      Httpc_eio.with_response c ?total_timeout ~body meth url (fun r ->
          let b = Buffer.create 100 in
          let rec loop () =
            match Httpc_eio.Body.next r.body with
            | Ok (Some s) ->
                Buffer.add_string b s;
                loop ()
            | Ok None -> Ok (r.status, Buffer.contents b)
            | Error e -> Error e
          in
          loop ())
  in
  let client_failed () =
    match !client_stop with Some (Fail, t) -> Some t | _ -> None
  in
  let run c p =
    let cancelled = ref None in
    let had_stop = !server_stop <> None in
    trace "request %d: %s, %d bytes, %s" p.id
      (match p.how with
      | Plain -> "plain"
      | Cancel d -> Printf.sprintf "cancelled after %.3f" d
      | Within d -> Printf.sprintf "within %.3f" d
      | Protected -> "protected")
      p.sent
      (match p.answer with
      | Echo -> "echo"
      | Pieces n -> Printf.sprintf "%d pieces" n
      | Raise -> "raise"
      | Never -> "no answer");
    let work () =
      match p.how with
      | Protected -> Eio.Cancel.protect (fun () -> send c p)
      | Plain | Within _ -> send c p
      | Cancel d ->
          Eio.Cancel.sub (fun context ->
              Eio.Fiber.first
                (fun () -> send c p)
                (fun () ->
                  sleep d;
                  trace "request %d: cancelled" p.id;
                  cancelled := Some (time ());
                  Hashtbl.replace ended p.id ();
                  Eio.Cancel.cancel context Stop;
                  Eio.Fiber.await_cancel ()))
    in
    let r = match work () with r -> Ok r | exception e -> Error e in
    Hashtbl.replace ended p.id ();
    let now = time () in
    client_last := Float.max !client_last now;
    let by_switch = if p.how = Protected then None else client_failed () in
    let cancelled =
      match (!cancelled, by_switch) with
      | Some a, Some b -> Some (Float.min a b)
      | (Some _ as t), None | None, t -> t
    in
    (match cancelled with
    | Some t when now -. t > 0.1 ->
        violation "request %d ends %.3f s after its cancellation" p.id (now -. t)
    | _ -> ());
    match r with
    | Error (Eio.Cancel.Cancelled _) ->
        trace "request %d: Cancelled" p.id;
        if cancelled = None then violation "request %d: Cancelled" p.id
    | Error e -> violation "request %d: %s" p.id (Printexc.to_string e)
    | Ok (Ok (status, body)) -> (
        trace "request %d: %d, %d bytes" p.id status (String.length body);
        match p.answer with
        | Never ->
            if !server_stop = None then
              violation "request %d: an answer from nobody" p.id
        | Raise -> if status <> 500 then violation "request %d: %d" p.id status
        | Echo | Pieces _ ->
            if status = 200 then (
              if body <> expected p then
                violation "request %d: another response" p.id)
            else if !server_stop = None then
              violation "request %d: %d" p.id status)
    | Ok (Error e) ->
        trace "request %d: %s" p.id (C.error_to_string e);
        let expected =
          cancelled <> None
          ||
          match (e.reason, p.how) with
          | `Timeout _, Within _ -> true
          | `Client_closed, _ when !client_stop <> None ->
              client_failed () = None
          | _ -> (
              match !server_stop with
              | None -> false
              | Some (Drain, _) ->
                  (* What it had begun, it finishes. *)
                  had_stop || not (Hashtbl.mem handling p.id)
              | Some _ -> true)
        in
        let expected =
          expected
          || match !client_stop with Some (Close, _) -> true | _ -> false
        in
        if not expected then
          violation "request %d fails: %s" p.id (C.error_to_string e)
  in
  let use () =
    let check_close = chance 0.3 in
    let stop_at =
      if chance 0.4 then Some (float 4., pick [ Fail; Close ]) else None
    in
    (match
       Eio.Switch.run (fun sw ->
           let c =
             Httpc_eio.create ~sw ~net ~clock
               ~tls:(if tls then C.Ocaml_tls authenticator else No_tls)
               ~config:
                 {
                   C.default_config with
                   protocols;
                   max_connections = 1 + int 3;
                   idle_timeout = pick [ 0.5; 60. ];
                 }
               ~on_error:(fun e ->
                 violation "the client's on_error: %s" (Printexc.to_string e))
               ()
           in
           client := Some c;
           let left = ref (List.length plans) in
           let last () =
             decr left;
             if !left = 0 && check_close && !client_stop = None then (
               Httpc_eio.close c;
               sleep 3.;
               if !client_opened > 0 && !client_stop = None then
                 violation "%d sockets left by [close]" !client_opened;
               client_last := time ())
           in
           List.iter
             (fun p ->
               Eio.Fiber.fork ~sw (fun () ->
                   if p.how = Protected then
                     Eio.Cancel.protect (fun () ->
                         sleep p.at;
                         run c p)
                   else (
                     sleep p.at;
                     run c p);
                   last ()))
             plans;
           Option.iter
             (fun (t, how) ->
               Eio.Fiber.fork_daemon ~sw (fun () ->
                   sleep t;
                   trace "the client: %s" (stop_name how);
                   client_stop := Some (how, time ());
                   client_last := Float.max !client_last (time ());
                   (match how with
                   | Fail -> Eio.Switch.fail sw Stop
                   | _ -> Httpc_eio.close c);
                   `Stop_daemon))
             stop_at)
     with
    | () ->
        if client_failed () <> None then violation "the client's switch returns"
    | exception Stop when client_failed () <> None -> ()
    | exception e -> violation "the client's switch: %s" (Printexc.to_string e));
    trace "the client's switch has ended";
    if time () -. !client_last > 5. then
      violation "the client's switch ends %.1f s later" (time () -. !client_last);
    let c = Option.get !client in
    if Httpc_eio.connections c > 0 then
      violation "%d connections of the client left" (Httpc_eio.connections c)
  in
  let how_server = pick [ Fail; Close; Drain ] in
  let early = if chance 0.3 then Some (float 4.) else None in
  Eio.Fiber.first
    (fun () ->
      Eio.Fiber.all
        [
          serve;
          (fun () ->
            use ();
            stop_server how_server);
          (fun () ->
            Option.iter
              (fun t ->
                sleep t;
                stop_server how_server)
              early);
        ])
    (fun () ->
      sleep 5000.;
      violation "it never ends");
  if !opened <> 0 then violation "%d sockets left open" !opened;
  List.iter
    (fun (what, n) ->
      if !n <> 1 then violation "the stream of %s: released %d times" what !n)
    !streams

let run_seed seed =
  violations := [];
  let rng = Random.State.make [| seed; 5 |] in
  (try
     Eio_mock.Backend.run_full (fun env ->
         Mtime_clock.reset (fun () -> Eio.Time.now env#clock);
         Eio.Fiber.with_binding env#debug#traceln
           {
             traceln =
               (fun ?__POS__:_ fmt ->
                 Format.ikfprintf ignore Format.err_formatter fmt);
           }
           (fun () -> run_plans rng env))
   with e -> violation "exception: %s" (Printexc.to_string e));
  List.rev !violations

let () =
  match Sys.argv with
  | [| _; seed |] ->
      verbose := true;
      List.iter (Printf.printf "%s\n") (run_seed (int_of_string seed))
  | _ ->
      let first, last =
        match Sys.argv with
        | [| _; first; last |] -> (int_of_string first, int_of_string last)
        | _ -> (1, 1000)
      in
      let failed = ref 0 in
      for seed = first to last do
        match run_seed seed with
        | [] -> ()
        | l ->
            incr failed;
            if !failed <= 20 then
              Printf.printf "seed %d: %s\n%!" seed (String.concat "; " l)
      done;
      Printf.printf "%d seeds, %d with a violation\n" (last - first + 1) !failed
