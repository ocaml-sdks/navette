(* httpc against httpd on the virtual runner, with schedules drawn at random:
   for each seed, a protocol, TLS by ocaml-tls or none, settings for each side,
   sockets that hold few bytes or many, and requests made at any time, whose
   bodies and responses go whole or in pieces, compressed or not, with or
   without a length and trailers. Handlers answer late, do not read all the
   body, raise, or switch to another protocol; the program that sends a
   request sometimes stops reading, or gives up. The client is sometimes
   closed, and the server drained, with another one to take its place.

   Each side respects the protocol, so what must hold is simple:

   - a request that nobody gives up succeeds, with the response that its
     handler gave: the status, the body to the byte, and the trailers;
   - its handler gets the body that was sent, and a request that must not be
     sent twice has one handler;
   - a request made before [close] is served, and one made after is refused;
   - a response cut by its handler is not taken for a whole one;
   - each stream given as a body is released, once;
   - in the end, neither side has a connection or a timer left.

   [test_pair_random.exe SEED] runs one seed and prints what happens;
   [test_pair_random.exe FROM TO] runs many. *)

open Httpc_test_support

(* As the drivers' [catch], which lets a cancellation through. *)
module R = struct
  include Vrun

  let catch f h =
    Vrun.catch f (function
      | Vrun.Cancelled -> Vrun.fail Vrun.Cancelled
      | e -> h e)
end

module C = Httpc.Client
module Client = C.Make (R)
module S = Httpd.Server.Make (R)

(* What handlers raise. *)
exception On_purpose

let ( let* ) = Vrun.bind
let return = Vrun.return
let verbose = ref false

let trace fmt =
  Printf.ksprintf
    (fun s -> if !verbose then Printf.printf "%8.3f %s\n%!" (Vrun.now ()) s)
    fmt

let violations : string list ref = ref []

let violation fmt =
  Printf.ksprintf
    (fun s ->
      trace "VIOLATION: %s" s;
      violations := s :: !violations)
    fmt

let sleep d =
  if d <= 0. then return ()
  else
    Vrun.wait (fun k ->
        Vrun.after d k;
        ignore)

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

(* The bytes that request [id] sends, and those that it gets, which compress
   somewhat. *)
let bytes ~id len =
  String.init len (fun i ->
      Char.chr (((id * 31) + (i / 7 * (i / 100))) land 255))

(* How a body goes: whole, or in pieces of these sizes, each after a delay. *)
type shape = Whole | Pieces of { sized : bool; push : bool; delays : float }

type answer =
  | Echo  (** the request's body, once read *)
  | Bytes of int  (** without reading it, or not all of it *)
  | Raise
  | Cut of int  (** a body that fails after that many bytes *)
  | Switch  (** to another protocol, which echoes *)

type reader =
  | All
  | Slowly of float
  | Leave of int  (** gives up after that many bytes *)
  | Within of float  (** a time limit for all of it *)
  | Cancel of float  (** cancelled then *)

type plan = {
  id : int;
  meth : C.meth;
  sent : int;  (** the length of the body *)
  sent_as : shape;
  answer : answer;
  late : float;
  given_as : shape;
  read_some : bool;
  compress : bool;
  trailers : bool;
  reader : reader;
  at : float;
}

let shape_name = function
  | Whole -> "whole"
  | Pieces { sized; push; delays } ->
      Printf.sprintf "in pieces%s%s (%.2f)"
        (if sized then ", with a length" else "")
        (if push then ", pushed" else "")
        delays

type outcome = { mutable handlers : int; mutable ended : bool }

let same what id expected got =
  if expected <> got then
    violation "request %d: %s: %d bytes, not the %d expected%s" id what
      (String.length got) (String.length expected)
      (if String.length expected = String.length got then
         ", or not the same ones"
       else "")

let run_seed seed =
  violations := [];
  Vrun.reset ();
  let rng = Random.State.make [| seed; 77 |] in
  let int n = Random.State.int rng n in
  let float d = Random.State.float rng d in
  let chance p = Random.State.float rng 1. < p in
  let pick l = List.nth l (int (List.length l)) in
  let tls = chance 0.4 and h2 = chance 0.5 in
  Vrun.pipe_capacity := pick [ 50; 1000; 65536; 65536 ];
  let most = min 200_000 (!Vrun.pipe_capacity * 60) in
  let size () =
    match int 5 with 0 -> 0 | 1 -> int 10 | 2 -> int 1000 | _ -> int most
  in
  let shape () =
    if chance 0.4 then Whole
    else
      Pieces
        {
          sized = chance 0.5;
          push = chance 0.4;
          delays = pick [ 0.; 0.; 0.01; 0.3 ];
        }
  in
  let config =
    {
      C.default_config with
      protocols =
        (match (tls, h2) with
        | false, false -> [ `Http1 ]
        | false, true -> [ `Http2_cleartext ]
        | true, false -> [ `Http1 ]
        | true, true -> [ `Http1; `Http2 ]);
      max_connections = 1 + int 4;
      http2_stream_window = pick [ 65535; 1_000_000 ];
      idle_timeout = pick [ 0.5; 60. ];
      max_lifetime = pick [ 2.; infinity; infinity ];
      non_idempotent_reuse = pick [ 0.; 5.; infinity ];
    }
  in
  let server_config =
    {
      Httpd.Server.default_config with
      max_concurrent_streams = pick [ 1; 3; 100 ];
      stream_window = pick [ 65535; 1_000_000 ];
      idle_timeout = pick [ 1.; 60. ];
    }
  in
  trace "TLS: %b, HTTP/2: %b, sockets of %d bytes, %d connections" tls h2
    !Vrun.pipe_capacity config.max_connections;
  let plan id =
    let answer =
      match int 12 with
      | 0 -> Raise
      | 1 -> Cut (int (min most 5000))
      | 2 when not h2 -> Switch
      | 3 | 4 | 5 -> Bytes (size ())
      | _ -> Echo
    in
    let meth =
      if answer = Switch then `GET else pick [ `GET; `POST; `PUT; `POST; `HEAD ]
    in
    {
      id;
      meth;
      sent = (match meth with `GET | `HEAD -> 0 | _ -> size ());
      sent_as = shape ();
      answer;
      late = pick [ 0.; 0.; float 1. ];
      given_as = shape ();
      read_some = chance 0.5;
      compress = chance 0.4;
      trailers = chance 0.3;
      reader =
        (match int 10 with
        | 0 -> Slowly (float 0.2)
        | 1 -> Leave (int 2000)
        | 2 -> Within (float 1.)
        | 3 -> Cancel (float 1.)
        | _ -> All);
      at = pick [ 0.; float 5.; float 5. ];
    }
  in
  let plans = List.init (1 + int 14) plan in
  let outcomes =
    List.map (fun p -> (p.id, { handlers = 0; ended = false })) plans
  in
  (* The streams given as bodies, and how many times each was released. *)
  let streams : (string * int ref) list ref = ref [] in
  let stream what =
    let n = ref 0 in
    streams := (what, n) :: !streams;
    fun () -> incr n
  in
  let pieces ?fail delays s =
    let pos = ref 0 in
    let sizes = pick [ 1000; 20_000; 100_000 ] in
    fun () ->
      let* () = sleep (if delays > 0. then float delays else 0.) in
      let left = String.length s - !pos in
      if left = 0 then
        match fail with Some e -> Vrun.fail e | None -> return None
      else
        let n = min left (1 + int sizes) in
        let piece = String.sub s !pos n in
        pos := !pos + n;
        return (Some piece)
  in
  let handler (req : S.request) =
    let id =
      int_of_string (String.sub req.target 1 (String.length req.target - 1))
    in
    let p = List.nth plans id in
    let o = List.assoc id outcomes in
    o.handlers <- o.handlers + 1;
    trace "request %d: handler %d" id o.handlers;
    if req.https <> tls then violation "request %d: https is %b" id req.https;
    let* () = sleep p.late in
    let respond ?fail s =
      let trailers =
        if p.trailers then
          Some (fun () -> return [ ("x-end", string_of_int id) ])
        else None
      in
      let body =
        match p.given_as with
        | Whole when fail = None && not p.trailers -> S.String s
        | shape ->
            let sized, push, delays =
              match shape with
              | Pieces { sized; push; delays } -> (sized, push, delays)
              | Whole -> (false, false, 0.)
            in
            let release = stream (Printf.sprintf "response %d" id) in
            (* Trailers go after chunks, not after a length. *)
            let length =
              if sized && not p.trailers then
                Some
                  (Int64.of_int
                     (String.length s + if fail = None then 0 else 10))
              else None
            in
            let next = pieces ?fail delays s in
            if push then
              S.push_stream ?length ~release req (fun write ->
                  let rec loop () =
                    let* piece = next () in
                    match piece with
                    | None -> return ()
                    | Some piece -> (
                        let* r = write piece in
                        match r with Ok () -> loop () | Error _ -> return ())
                  in
                  loop ())
            else S.stream ?length ~release next
      in
      let resp =
        S.response ~headers:[ ("x-id", string_of_int id) ] ?trailers 200 body
      in
      return (if p.compress then S.compress_response req resp else resp)
    in
    match p.answer with
    | Raise -> raise On_purpose
    | Echo -> (
        let* body = S.Body.to_string ~max:max_int req.body in
        match body with
        | Ok s ->
            same "the request's body" id (bytes ~id p.sent) s;
            respond s
        | Error _ -> respond "cut")
    | Bytes n ->
        let* () =
          if p.read_some then
            let* r = S.Body.next req.body in
            match r with
            | Ok (Some s) ->
                let sent = bytes ~id p.sent in
                if not (String.starts_with ~prefix:s sent) then
                  violation "request %d: the start of its body" id;
                return ()
            | _ -> return ()
          else return ()
        in
        respond (bytes ~id n)
    | Cut n -> respond ~fail:On_purpose (bytes ~id n)
    | Switch ->
        return
          (S.upgrade ~protocol:"echo" (fun u ->
               let rec loop () =
                 let* r = S.Upgraded.read u in
                 match r with
                 | Ok (Some s) -> (
                     let* w = S.Upgraded.write u s in
                     match w with Ok () -> loop () | Error _ -> return ())
                 | Ok None | Error _ -> return ()
               in
               loop ()))
  in
  let new_server () =
    S.create
      ?tls:(if tls then Some (Lazy.force server_tls) else None)
      ~config:server_config
      ~on_error:(fun _ e _ ->
        match e with
        | On_purpose -> ()
        | e -> trace "on_error: %s" (Printexc.to_string e))
      () handler
  in
  let server = ref (new_server ()) in
  let servers = ref [ !server ] in
  (Vrun.hosts :=
     fun _ ->
       let server = !server in
       Vrun.Pipe (fun socket -> Vrun.spawn () (fun () -> S.serve server socket)));
  let client =
    Client.create
      ~tls:(if tls then C.Ocaml_tls authenticator else No_tls)
      ~config
      ~on_error:(fun e -> violation "on_error: %s" (Printexc.to_string e))
      ()
  in
  let closed = ref false and drained = ref infinity in
  let base = if tls then "https://127.0.0.1/" else "http://127.0.0.1/" in
  let failed p o (e : C.error) =
    trace "request %d: %s" p.id (C.error_to_string e);
    let gave_up =
      match (p.reader, e.reason) with
      | Within _, `Timeout _ -> true
      | _ -> false
    in
    (* The connection of a request that must not be sent twice may be the one
       that a drained server closes at that moment. *)
    let lost =
      (not (C.is_retryable_unsent e))
      && p.meth = `POST && !drained < infinity && o.handlers = 0
    in
    if not (gave_up || lost) then
      violation "request %d failed: %s" p.id (C.error_to_string e)
  in
  let expected p =
    match p.answer with
    | Echo -> bytes ~id:p.id p.sent
    | Bytes n | Cut n -> bytes ~id:p.id n
    | Raise | Switch -> ""
  in
  let read p (resp : Client.response) =
    let id = p.id in
    trace "request %d: %d" id resp.status;
    let status = if p.answer = Raise then 500 else 200 in
    if resp.status <> status then violation "request %d: %d" id resp.status;
    if
      status = 200
      && List.assoc_opt "x-id" resp.headers <> Some (string_of_int id)
    then violation "request %d: the response of another" id;
    let b = Buffer.create 100 in
    let expected = if p.meth = `HEAD then "" else expected p in
    let rec loop () =
      match p.reader with
      | Leave n when Buffer.length b >= n ->
          Client.Body.abort resp.body;
          return (Ok ())
      | _ -> (
          let* () =
            match p.reader with Slowly d -> sleep d | _ -> return ()
          in
          let* r = Client.Body.next resp.body in
          match r with
          | Ok (Some s) ->
              Buffer.add_string b s;
              loop ()
          | Ok None ->
              (match p.answer with
              | Cut _ when p.meth <> `HEAD ->
                  violation "request %d: a cut response taken for whole" id
              | Raise -> ()
              | _ ->
                  same "the response" id expected (Buffer.contents b);
                  let trailers = Client.Body.trailers resp.body in
                  if
                    p.meth <> `HEAD && p.trailers
                    && List.assoc_opt "x-end" trailers
                       <> Some (string_of_int id)
                  then violation "request %d: no trailers" id);
              return (Ok ())
          | Error e -> (
              match p.answer with
              | Cut _ ->
                  if
                    not
                      (String.starts_with ~prefix:(Buffer.contents b) expected)
                  then violation "request %d: the start of the response" id;
                  return (Ok ())
              | _ -> return (Error e)))
    in
    loop ()
  in
  let switch p =
    let* r =
      Client.upgrade client ~protocol:"echo" `GET (base ^ string_of_int p.id)
    in
    match r with
    | Error e -> return (Error e)
    | Ok (`Response r) ->
        violation "request %d: not switched: %d" p.id r.status;
        Client.Body.abort r.body;
        return (Ok ())
    | Ok (`Upgraded u) ->
        let sent = bytes ~id:p.id (int most) in
        let next = pieces 0.01 sent in
        let rec write () =
          let* piece = next () in
          match piece with
          | None -> return ()
          | Some s -> (
              let* w = Client.Upgraded.write u s in
              match w with
              | Ok () -> write ()
              | Error e ->
                  violation "request %d: write: %s" p.id (C.error_to_string e);
                  return ())
        in
        Vrun.spawn () write;
        let b = Buffer.create 100 in
        let rec read () =
          if Buffer.length b >= String.length sent then return ()
          else
            let* r = Client.Upgraded.read u in
            match r with
            | Ok (Some s) ->
                Buffer.add_string b s;
                read ()
            | Ok None -> return ()
            | Error e ->
                violation "request %d: read: %s" p.id (C.error_to_string e);
                return ()
        in
        let* () = read () in
        same "the echo" p.id sent (Buffer.contents b);
        Client.Upgraded.close u;
        return (Ok ())
  in
  let send p =
    let o = List.assoc p.id outcomes in
    let after_close = !closed in
    trace "request %d: %s, %d bytes %s, %s, %s%s%s, read %s" p.id
      (Navette_kit.Method.to_string p.meth)
      p.sent (shape_name p.sent_as)
      (match p.answer with
      | Echo -> "echo"
      | Bytes n -> Printf.sprintf "%d bytes" n
      | Raise -> "raise"
      | Cut n -> Printf.sprintf "cut after %d bytes" n
      | Switch -> "switch")
      (shape_name p.given_as)
      (if p.compress then ", compressed" else "")
      (if p.trailers then ", trailers" else "")
      (match p.reader with
      | All -> "whole"
      | Slowly d -> Printf.sprintf "slowly (%.3f)" d
      | Leave n -> Printf.sprintf "up to %d bytes" n
      | Within d -> Printf.sprintf "within %.3f s" d
      | Cancel d -> Printf.sprintf "until %.3f s" d);
    let sent = bytes ~id:p.id p.sent in
    let body : Client.body =
      match p.sent_as with
      | _ when p.sent = 0 -> Empty
      | Whole -> String sent
      | Pieces { sized; delays; _ } ->
          let length = if sized then Some (Int64.of_int p.sent) else None in
          Client.stream ?length
            ~release:(stream (Printf.sprintf "request %d" p.id))
            (pieces delays sent)
    in
    let total_timeout = match p.reader with Within d -> Some d | _ -> None in
    let work =
      if p.answer = Switch then switch p
      else
        Client.with_response client ?total_timeout ~decompress:true ~body p.meth
          (base ^ string_of_int p.id)
          (read p)
    in
    (match p.reader with
    | Cancel d when p.answer <> Switch ->
        Vrun.after d (fun () -> Vrun.cancel work)
    | _ -> ());
    let* r =
      Vrun.catch
        (fun () -> Vrun.bind work (fun r -> return (Some r)))
        (function
          | Vrun.Cancelled -> return None
          | e ->
              violation "request %d: exception: %s" p.id (Printexc.to_string e);
              return None)
    in
    o.ended <- true;
    trace "request %d: ended" p.id;
    (match r with
    | Some (Error { reason = `Client_closed; _ }) when after_close -> ()
    | Some (Ok ()) when after_close ->
        violation "request %d: served, after close" p.id
    | Some (Error e) -> failed p o e
    | Some (Ok ()) ->
        if o.handlers = 0 then violation "request %d: no handler" p.id
    | None -> ());
    return ()
  in
  List.iter
    (fun p -> Vrun.after p.at (fun () -> Vrun.spawn () (fun () -> send p)))
    plans;
  if chance 0.25 then
    Vrun.after (float 5.) (fun () ->
        trace "the client is closed";
        closed := true;
        Client.close client);
  if chance 0.3 then
    Vrun.after (float 5.) (fun () ->
        trace "the server is drained";
        drained := Vrun.now ();
        let old = !server in
        server := new_server ();
        servers := !server :: !servers;
        Vrun.spawn () (fun () -> S.drain ~timeout:infinity old));
  let settle d =
    try Vrun.settle ~d ()
    with e -> violation "exception: %s" (Printexc.to_string e)
  in
  let rounds = ref 0 in
  while
    (Vrun.now () < 6. || List.exists (fun (_, o) -> not o.ended) outcomes)
    && !rounds < 500
  do
    incr rounds;
    settle 1.
  done;
  List.iter
    (fun (id, o) -> if not o.ended then violation "request %d never ends" id)
    outcomes;
  Client.close client;
  settle 200.;
  if Client.connections client > 0 then
    violation "the client has %d connections left" (Client.connections client);
  List.iter
    (fun s ->
      if S.connections s > 0 then
        violation "a server has %d connections left" (S.connections s))
    !servers;
  List.iter
    (fun (what, n) ->
      if !n <> 1 then violation "the stream of %s: released %d times" what !n)
    !streams;
  if !Vrun.timers <> [] then
    violation "%d timers left" (List.length !Vrun.timers);
  List.iter
    (fun p ->
      let o = List.assoc p.id outcomes in
      if p.meth = `POST && o.handlers > 1 then
        violation "request %d: a POST with %d handlers" p.id o.handlers)
    plans;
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
        | _ -> (1, 500)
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
