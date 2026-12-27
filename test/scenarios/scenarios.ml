(* What each driver must do the same, over real sockets, with a peer that is
   slow, stops, or cuts the connection: the expected output is the same for
   all, scenarios.expected.

   The peers are threads that use blocking sockets, and none of navette. What is
   printed does not depend on the speed of the machine, nor on the system. *)

module C = Httpc.Client

let print fmt = Printf.printf (fmt ^^ "\n%!")
let size = 3_000_000
let big = String.init size (fun i -> Char.chr (i * 7 / 100 land 255))

(* {1 Peers} *)

(* No read or write of a peer waits for ever: 20 s at most. On Windows, OCaml 5.4
   gives the seconds to the system, which takes them for milliseconds. *)
let limits fd =
  let limit = if Sys.win32 then 20_000. else 20. in
  Unix.setsockopt_float fd SO_RCVTIMEO limit;
  Unix.setsockopt_float fd SO_SNDTIMEO limit

(* What a peer saw, or its failure, which is then in the output. *)
let saying f = try f () with e -> Printexc.to_string e
let close fd = try Unix.close fd with Unix.Unix_error _ -> ()

(* Closes with a reset instead of an end. *)
let reset fd =
  Unix.setsockopt_optint fd SO_LINGER (Some 0);
  close fd

let send fd s =
  let rec go off =
    if off < String.length s then
      go (off + Unix.write_substring fd s off (String.length s - off))
  in
  go 0

(* Up to 64 KiB; [""] once the other side has closed. *)
let receive fd =
  let b = Bytes.create 65536 in
  match Unix.read fd b 0 65536 with
  | n -> Bytes.sub_string b 0 n
  | exception Unix.Unix_error ((ECONNRESET | ECONNABORTED | EPIPE), _, _) -> ""

(* What comes until [stop] says that it has it all, or the end. *)
let receive_until fd stop =
  let b = Buffer.create 1000 in
  let rec go () =
    if not (stop b) then
      match receive fd with
      | "" -> ()
      | s ->
          Buffer.add_string b s;
          go ()
  in
  go ();
  Buffer.contents b

let find s sub =
  let n = String.length sub in
  let rec go i =
    if i + n > String.length s then None
    else if String.sub s i n = sub then Some (i + n)
    else go (i + 1)
  in
  go 0

(* A request without a body; the start of a body may come with it. *)
let receive_head fd =
  receive_until fd (fun b -> find (Buffer.contents b) "\r\n\r\n" <> None)

let listen () =
  let fd = Unix.socket ~cloexec:true PF_INET SOCK_STREAM 0 in
  Unix.bind fd (ADDR_INET (Unix.inet_addr_loopback, 0));
  Unix.listen fd 16;
  match Unix.getsockname fd with
  | ADDR_INET (_, port) -> (fd, port)
  | ADDR_UNIX _ -> assert false

let connect port =
  let fd = Unix.socket ~cloexec:true PF_INET SOCK_STREAM 0 in
  Unix.connect fd (ADDR_INET (Unix.inet_addr_loopback, port));
  limits fd;
  fd

let accept listener =
  let fd, _ = Unix.accept ~cloexec:true listener in
  limits fd;
  fd

(* Copies what comes from [a] to [b], slowly if [slow], up to [most] bytes: both
   are then closed, without a word of TLS. *)
let copy a b ~slow ~most =
  let rec go left =
    if slow then Thread.delay 0.001;
    match receive a with
    | "" -> ( try Unix.shutdown b SHUTDOWN_SEND with Unix.Unix_error _ -> ())
    | s ->
        send b (String.sub s 0 (min left (String.length s)));
        if String.length s < left then go (left - String.length s)
        else
          List.iter
            (fun fd ->
              try Unix.shutdown fd SHUTDOWN_ALL with Unix.Unix_error _ -> ())
            [ a; b ]
  in
  try go most with Unix.Unix_error _ -> ()

(* What a driver gives. *)
module type DRIVER = sig
  module Client : C.S
  module Server : Httpd.Server.S

  val pause : float -> unit Client.io

  val client : https:bool -> C.config -> Client.t
  (** One that trusts [Certs.ca]. *)

  val server :
    https:bool ->
    Httpd.Server.config ->
    Server.handler ->
    (Server.t * int * (unit -> unit Client.io)) Client.io
  (** The server, its port, and what waits for the end of [listen] and closes
      its socket. *)
end

module Make (D : DRIVER) = struct
  module Client = D.Client
  module Server = D.Server

  let ( let* ) = Client.Io.bind
  let return = Client.Io.return

  (* The result of [f], which blocks, from a thread of its own. *)
  let in_thread f =
    let result = Atomic.make None in
    let (_ : Thread.t) =
      Thread.create
        (fun () ->
          let r = try Ok (f ()) with e -> Error e in
          Atomic.set result (Some r))
        ()
    in
    fun () ->
      let rec wait () =
        match Atomic.get result with
        | None ->
            let* () = D.pause 0.005 in
            wait ()
        | Some (Ok v) -> return v
        | Some (Error e) -> Client.Io.fail e
      in
      wait ()

  let rec eventually ?(tries = 1000) what f =
    if f () then return ()
    else if tries = 0 then (
      print "%s: never" what;
      return ())
    else
      let* () = D.pause 0.01 in
      eventually ~tries:(tries - 1) what f

  let error (e : C.error) =
    match e.reason with `Timeout _ -> "timeout" | _ -> "failure"

  let whole (resp : Client.response) =
    let* b = Client.Body.to_string ~max:max_int resp.body in
    return
      (Ok
         (match b with
         | Ok b when b = big -> Printf.sprintf "%d, all of it" resp.status
         | Ok b when String.length b > 100 ->
             Printf.sprintf "%d, %d bytes" resp.status (String.length b)
         | Ok b -> Printf.sprintf "%d, %S" resp.status b
         | Error e -> Printf.sprintf "%d, then a %s" resp.status (error e)))

  let get client what ?body ?(meth = `GET) url =
    let* r = Client.with_response client ?body meth url whole in
    (match r with
    | Ok s -> print "%s: %s" what s
    | Error e -> print "%s: %s" what (error e));
    return ()

  let limited =
    {
      C.default_config with
      protocols = [ `Http1 ];
      response_timeout = 0.3;
      read_timeout = 0.3;
    }

  let patient = { C.default_config with protocols = [ `Http1 ] }

  let finish client =
    Client.close client;
    eventually "no connection left" (fun () -> Client.connections client = 0)

  (* {1 The client, and a peer that is a script} *)

  (* [peer] accepts connections and says what it saw; [f] is given the
     client and the URL. *)
  let with_peer label ?(config = patient) peer f =
    print "== the client: %s" label;
    let listener, port = listen () in
    let seen =
      in_thread (fun () ->
          Fun.protect
            ~finally:(fun () -> close listener)
            (fun () -> saying (fun () -> peer (fun () -> accept listener))))
    in
    let client = D.client ~https:false config in
    let* () = f client (Printf.sprintf "http://127.0.0.1:%d/" port) in
    let* seen = seen () in
    if seen <> "" then print "the peer: %s" seen;
    finish client

  (* A connection, one request, and what [answer] does with it. *)
  let once answer accept =
    let fd = accept () in
    ignore (receive_head fd : string);
    answer fd;
    close fd;
    ""

  let ok = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"

  let until_gone fd =
    match receive_until fd (fun _ -> false) with
    | _ -> "the client left"
    | exception Unix.Unix_error ((EAGAIN | EWOULDBLOCK | ETIMEDOUT), _, _) ->
        "the client is still there"

  let clients () =
    let* () =
      with_peer "an upload to a peer that reads slowly"
        (fun accept ->
          let fd = accept () in
          let n = ref 0 and start = receive_head fd in
          let body = Buffer.create size in
          Buffer.add_string body
            (match find start "\r\n\r\n" with
            | Some i -> String.sub start i (String.length start - i)
            | None -> "");
          let rec go () =
            if Buffer.length body < size then (
              incr n;
              if !n mod 4 = 0 then Thread.delay 0.002;
              match receive fd with
              | "" -> ()
              | s ->
                  Buffer.add_string body s;
                  go ())
          in
          go ();
          send fd ok;
          close fd;
          if Buffer.contents body = big then "all of it" else "another body")
        (fun client url ->
          get client "upload" ~meth:`POST ~body:(String big) url)
    in
    let* () =
      with_peer "a response a byte at a time"
        (once (fun fd ->
             String.iter
               (fun c ->
                 send fd (String.make 1 c);
                 Thread.delay 0.001)
               "HTTP/1.1 200 OK\r\n\
                Transfer-Encoding: chunked\r\n\
                \r\n\
                5\r\n\
                hello\r\n\
                0\r\n\
                \r\n"))
        (fun client url -> get client "response" url)
    in
    let* () =
      with_peer "a body until the end of the connection"
        (once (fun fd -> send fd ("HTTP/1.0 200 OK\r\n\r\n" ^ big)))
        (fun client url -> get client "response" url)
    in
    let* () =
      with_peer "the peer ends its side, then the client asks again"
        (fun accept ->
          let answer () =
            let fd = accept () in
            ignore (receive_head fd : string);
            send fd ok;
            Unix.shutdown fd SHUTDOWN_SEND;
            let r = until_gone fd in
            close fd;
            r
          in
          let first = answer () in
          first ^ ", " ^ answer ())
        (fun client url ->
          let* () = get client "first" url in
          let* () =
            eventually "the connection closes" (fun () ->
                Client.connections client = 0)
          in
          get client "second" url)
    in
    let* () =
      with_peer "a reset before the response"
        (fun accept ->
          let fd = accept () in
          ignore (receive_head fd : string);
          reset fd;
          "")
        (fun client url -> get client "response" ~meth:`POST url)
    in
    let* () =
      with_peer "a reset in the body"
        (fun accept ->
          let fd = accept () in
          ignore (receive_head fd : string);
          send fd "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello";
          (* The response may be lost, if the reset comes with it. *)
          Thread.delay 0.2;
          reset fd;
          "")
        (fun client url -> get client "response" url)
    in
    let* () =
      with_peer "an end in the body"
        (once (fun fd ->
             send fd "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello"))
        (fun client url -> get client "response" url)
    in
    let* () =
      with_peer "a peer that never answers" ~config:limited
        (fun accept ->
          let fd = accept () in
          let r = until_gone fd in
          close fd;
          r)
        (fun client url -> get client "response" url)
    in
    let* () =
      with_peer "a peer that stops in the body" ~config:limited
        (fun accept ->
          let fd = accept () in
          ignore (receive_head fd : string);
          send fd "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello";
          let r = until_gone fd in
          close fd;
          r)
        (fun client url -> get client "response" url)
    in
    with_peer "a request that is cancelled"
      (fun accept ->
        let fd = accept () in
        let r = until_gone fd in
        close fd;
        r)
      (fun client url ->
        let* r =
          Client.Io.with_timeout client 0.2 (fun () ->
              get client "response" url)
        in
        print "cancelled: %b" (r = `Timeout);
        return ())

  (* {1 The server, and clients that are scripts} *)

  type seen = { mutable read : string; mutable released : int }

  let handler seen (r : Server.request) =
    let text s = Server.Io.return (Server.response 200 (String s)) in
    match r.target with
    | "/big" -> text big
    | "/endless" ->
        let piece = String.make 50_000 'x' in
        Server.Io.return
          (Server.response 200
             (Server.stream
                ~release:(fun () -> seen.released <- seen.released + 1)
                (fun () ->
                  Server.Io.map (fun () -> Some piece) (Server.Io.sleep r 0.001))))
    | "/upload" ->
        Server.Io.bind (Server.Body.to_string ~max:max_int r.body) (fun b ->
            seen.read <-
              (match b with
              | Ok b when b = big -> "all of it"
              | Ok b -> Printf.sprintf "%S" b
              | Error `Timeout -> "timeout"
              | Error _ -> "failure");
            text "read")
    | _ -> text "hello"

  let with_server label ?(https = false) ?(config = Httpd.Server.default_config)
      f =
    print "== the server: %s" label;
    let seen = { read = ""; released = 0 } in
    let* server, port, stopped = D.server ~https config (handler seen) in
    let* () = f server port seen in
    let* () =
      eventually "no connection left" (fun () -> Server.connections server = 0)
    in
    Server.close server;
    stopped ()

  let request ?(meth = "GET") ?(headers = "") target =
    Printf.sprintf "%s %s HTTP/1.1\r\nHost: localhost\r\n%s\r\n" meth target
      headers

  let closing = "Connection: close\r\n"

  (* What a connection says in answer to [request], until its end: the statuses,
     and the last body. *)
  let summary s =
    let rec statuses s =
      match find s "HTTP/1.1 " with
      | Some i ->
          let s = String.sub s i (String.length s - i) in
          String.sub s 0 (min 3 (String.length s)) :: statuses s
      | None -> []
    in
    let rec last s =
      match find s "\r\n\r\n" with
      | Some i -> last (String.sub s i (String.length s - i))
      | None -> s
    in
    (* [big] has no such things in it. *)
    let body = last s in
    String.concat " " (statuses (String.sub s 0 (min 1000 (String.length s))))
    ^ ", "
    ^ if body = big then "all of it" else Printf.sprintf "%S" body

  let raw port f =
    let* s =
      in_thread
        (fun () ->
          let fd = connect port in
          Fun.protect
            ~finally:(fun () -> close fd)
            (fun () -> saying (fun () -> f fd)))
        ()
    in
    if s <> "" then print "the peer: %s" s;
    return ()

  let all fd = receive_until fd (fun _ -> false)
  let default = Httpd.Server.default_config

  let servers () =
    let* () =
      with_server "a peer that reads slowly" (fun _ port _ ->
          raw port (fun fd ->
              send fd (request ~headers:closing "/big");
              let n = ref 0 in
              summary
                (receive_until fd (fun _ ->
                     incr n;
                     if !n mod 4 = 0 then Thread.delay 0.002;
                     false))))
    in
    let* () =
      with_server "a peer that ends its side after the request" (fun _ port _ ->
          raw port (fun fd ->
              send fd (request "/big");
              Unix.shutdown fd SHUTDOWN_SEND;
              summary (all fd)))
    in
    let* () =
      with_server "a request a byte at a time" (fun _ port _ ->
          raw port (fun fd ->
              String.iter
                (fun c ->
                  send fd (String.make 1 c);
                  Thread.delay 0.001)
                (request ~headers:closing "/");
              summary (all fd)))
    in
    let* () =
      with_server "two requests at once" (fun _ port _ ->
          raw port (fun fd ->
              send fd (request "/" ^ request ~headers:closing "/");
              let s = all fd in
              match find s "hello" with
              | Some i ->
                  "first "
                  ^ String.sub s (i - 5) 5
                  ^ "; "
                  ^ summary (String.sub s i (String.length s - i))
              | None -> summary s))
    in
    let* () =
      with_server "a peer that resets in the response" (fun _ port seen ->
          let* () =
            raw port (fun fd ->
                send fd (request "/endless");
                ignore (receive fd : string);
                reset fd;
                "")
          in
          let* () =
            eventually "the stream is released" (fun () -> seen.released > 0)
          in
          print "released: %d" seen.released;
          return ())
    in
    let* () =
      with_server "a peer that takes no more of the response"
        ~config:{ default with write_timeout = 0.3 } (fun _ port seen ->
          let stop = Atomic.make false in
          let peer =
            in_thread (fun () ->
                let fd = connect port in
                send fd (request "/endless");
                while not (Atomic.get stop) do
                  Thread.delay 0.01
                done;
                close fd)
          in
          let* () =
            eventually "the stream is released" (fun () -> seen.released > 0)
          in
          print "released: %d" seen.released;
          Atomic.set stop true;
          peer ())
    in
    let* () =
      with_server "a peer that stops in the head"
        ~config:{ default with header_timeout = 0.3 } (fun _ port _ ->
          raw port (fun fd ->
              send fd "GET / HTTP/1.1\r\nHost:";
              match all fd with
              | "" -> "closed"
              | s -> String.sub s 0 (min 12 (String.length s))))
    in
    let* () =
      with_server "a peer that stops in the body"
        ~config:{ default with read_timeout = 0.3 } (fun _ port seen ->
          let* () =
            raw port (fun fd ->
                send fd
                  (request ~meth:"POST" ~headers:"Content-Length: 100\r\n"
                     "/upload");
                send fd "hello";
                ignore (all fd : string);
                "")
          in
          print "the handler: %s" seen.read;
          return ())
    in
    with_server "a peer that resets in the body" (fun _ port seen ->
        let* () =
          raw port (fun fd ->
              send fd
                (request ~meth:"POST" ~headers:"Content-Length: 100\r\n"
                   "/upload");
              send fd "hello";
              Thread.delay 0.2;
              reset fd;
              "")
        in
        let* () =
          eventually "the handler has read" (fun () -> seen.read <> "")
        in
        print "the handler: %s" seen.read;
        return ())

  (* {1 Both, over TLS, through a peer that copies} *)

  (* Each connection of the client goes to the server, slowly or not, and is cut
     once [most] bytes of the server have come. *)
  let relay ~slow ~most port =
    let listener, relay_port = listen () in
    let over = Atomic.make false in
    let wait =
      in_thread (fun () ->
          let rec go threads =
            let fd = accept listener in
            if Atomic.get over then (
              close fd;
              List.iter Thread.join threads)
            else
              let t =
                Thread.create
                  (fun () ->
                    let server = connect port in
                    let up =
                      Thread.create
                        (fun () -> copy fd server ~slow ~most:max_int)
                        ()
                    in
                    copy server fd ~slow ~most;
                    Thread.join up;
                    close server;
                    close fd)
                  ()
              in
              go (t :: threads)
          in
          go [])
    in
    let stop () =
      Atomic.set over true;
      close (connect relay_port);
      let* () = wait () in
      close listener;
      return ()
    in
    (relay_port, stop)

  let both name protocols =
    let through label ~slow ~most f =
      with_server
        (name ^ ", " ^ label)
        ~https:true
        (fun _ port seen ->
          let port, stop = relay ~slow ~most port in
          let client =
            D.client ~https:true { C.default_config with protocols }
          in
          let* () =
            f client (Printf.sprintf "https://127.0.0.1:%d" port) seen
          in
          let* () = finish client in
          stop ())
    in
    let* () =
      through "a slow network" ~slow:true ~most:max_int (fun client url seen ->
          let* () = get client "download" (url ^ "/big") in
          let* () =
            get client "upload" ~meth:`POST ~body:(String big) (url ^ "/upload")
          in
          print "the handler: %s" seen.read;
          return ())
    in
    through "a connection cut in the response" ~slow:false ~most:1_000_000
      (fun client url _ -> get client "download" (url ^ "/big"))

  let run () =
    (try Sys.set_signal Sys.sigpipe Signal_ignore with _ -> ());
    let* () = clients () in
    let* () = servers () in
    let* () = both "HTTP/1.1" [ `Http1 ] in
    both "HTTP/2" [ `Http1; `Http2 ]
end
