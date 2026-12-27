(* Descriptors, threads and memory: see leaks.ml. *)

open Httpc_test_support
module C = Httpc.Client
module Check = Leaks.Make (Httpc_async) (Httpd_async)
module Deferred = Async_kernel.Deferred
module Socket = Async_unix.Unix.Socket

let ( let* ) d f = Deferred.bind d ~f

let listener () =
  let sock =
    Socket.create Socket.Type.tcp |> fun s ->
    Socket.bind_inet s
      (Socket.Address.Inet.create Async_unix.Unix.Inet_addr.localhost ~port:0)
    |> Socket.listen ~backlog:16
  in
  (sock, Socket.Address.Inet.port (Socket.getsockname sock))

(* A port where nothing listens. *)
let unused_port () =
  let sock, port = listener () in
  let* () = Async_unix.Fd.close (Socket.fd sock) in
  Deferred.return port

let once ~https ~protocols () =
  let tls =
    if https then
      Some
        (Result.get_ok
           (Tls.Config.server
              ~certificates:(`Single ([ Certs.cert ], Certs.key))
              ()))
    else None
  in
  let server =
    Httpd_async.create ?tls ~on_error:(fun _ _ _ -> ()) Check.handler
  in
  let sock, port = listener () in
  let listening = Httpd_async.listen server sock in
  let* unused = unused_port () in
  let authenticator =
    X509.Authenticator.chain_of_trust
      ~time:(fun () -> Some (Ptime_clock.now ()))
      [ Certs.ca ]
  in
  let client =
    Httpc_async.create ~tls:(C.Ocaml_tls authenticator)
      ~config:{ C.default_config with protocols }
      ()
  in
  let url scheme port = Printf.sprintf "%s://127.0.0.1:%d" scheme port in
  let* () =
    Check.round client
      ~base:(url (if https then "https" else "http") port)
      ~others:
        [
          ("nobody", Some 0.03, url "http" unused);
          (* Each server waits for the end of what it takes for the start of a
             request, or of a TLS record. *)
          ( "the other scheme",
            Some 0.03,
            url (if https then "http" else "https") port );
        ]
  in
  Httpc_async.close client;
  Httpd_async.close server;
  let* () = listening in
  Async_unix.Fd.close (Socket.fd sock)

let () =
  let check label ~https protocols =
    Check.check label
      ~pause:(fun d -> Async_kernel.Clock_ns.after (Core.Time_ns.Span.of_sec d))
      (once ~https ~protocols)
  in
  Async_unix.Thread_safe.block_on_async_exn (fun () ->
      let* () = check "HTTP/1.1" ~https:false [ `Http1 ] in
      let* () = check "HTTP/2 in clear" ~https:false [ `Http2_cleartext ] in
      let* () = check "https, HTTP/1.1" ~https:true [ `Http1 ] in
      check "https, HTTP/2" ~https:true [ `Http1; `Http2 ])
