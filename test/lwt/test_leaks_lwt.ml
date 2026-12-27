(* Descriptors, threads and memory: see leaks.ml. *)

open Httpc_test_support
module C = Httpc.Client
module Check = Leaks.Make (Httpc_lwt) (Httpd_lwt)

let ( let* ) = Lwt.bind

let listener () =
  let sock = Lwt_unix.socket ~cloexec:true Unix.PF_INET Unix.SOCK_STREAM 0 in
  let* () = Lwt_unix.bind sock (Unix.ADDR_INET (Unix.inet_addr_loopback, 0)) in
  Lwt_unix.listen sock 16;
  match Lwt_unix.getsockname sock with
  | Unix.ADDR_INET (_, port) -> Lwt.return (sock, port)
  | _ -> assert false

(* A port where nothing listens. *)
let unused_port () =
  let* sock, port = listener () in
  let* () = Lwt_unix.close sock in
  Lwt.return port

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
    Httpd_lwt.create ?tls ~on_error:(fun _ _ _ -> ()) Check.handler
  in
  let* sock, port = listener () in
  let listening = Httpd_lwt.listen server sock in
  let* unused = unused_port () in
  let authenticator =
    X509.Authenticator.chain_of_trust
      ~time:(fun () -> Some (Ptime_clock.now ()))
      [ Certs.ca ]
  in
  let client =
    Httpc_lwt.create ~tls:(C.Ocaml_tls authenticator)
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
  Httpc_lwt.close client;
  Httpd_lwt.close server;
  let* () = listening in
  Lwt_unix.close sock

let () =
  let check label ~https protocols =
    Check.check label ~pause:Lwt_unix.sleep (once ~https ~protocols)
  in
  Lwt_main.run
    (let* () = check "HTTP/1.1" ~https:false [ `Http1 ] in
     let* () = check "HTTP/2 in clear" ~https:false [ `Http2_cleartext ] in
     let* () = check "https, HTTP/1.1" ~https:true [ `Http1 ] in
     check "https, HTTP/2" ~https:true [ `Http1; `Http2 ])
