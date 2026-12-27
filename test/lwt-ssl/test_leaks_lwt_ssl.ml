(* Descriptors, threads and memory: see leaks.ml. *)

open Httpc_test_support
module C = Httpc.Client
module Leaks = Leaks.Make (Httpc_lwt_ssl) (Httpd_lwt_ssl)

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

let once ~ca_file ~https ~protocols () =
  let context =
    if https then
      Some (Httpd_lwt_ssl.context ~certificate:([ Certs.cert ], Certs.key) ())
    else None
  in
  let server =
    Httpd_lwt_ssl.create ?context ~on_error:(fun _ _ _ -> ()) Leaks.handler
  in
  let* sock, port = listener () in
  let listening = Httpd_lwt_ssl.listen server sock in
  let* unused = unused_port () in
  let client =
    Httpc_lwt_ssl.create
      ~context:(Httpc_lwt_ssl.context ~ca_file ())
      ~config:{ C.default_config with protocols }
      ()
  in
  let url scheme port = Printf.sprintf "%s://127.0.0.1:%d" scheme port in
  let* () =
    Leaks.round client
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
  Httpc_lwt_ssl.close client;
  Httpd_lwt_ssl.close server;
  let* () = listening in
  Lwt_unix.close sock

let () =
  let ca_file = Filename.temp_file "leaks_lwt_ssl" ".pem" in
  at_exit (fun () -> Sys.remove ca_file);
  Out_channel.with_open_bin ca_file (fun oc ->
      output_string oc (X509.Certificate.encode_pem Certs.ca));
  let check label ~https protocols =
    Leaks.check label ~pause:Lwt_unix.sleep (once ~ca_file ~https ~protocols)
  in
  Lwt_main.run
    (let* () = check "HTTP/1.1" ~https:false [ `Http1 ] in
     let* () = check "HTTP/2 in clear" ~https:false [ `Http2_cleartext ] in
     let* () = check "https, HTTP/1.1" ~https:true [ `Http1 ] in
     check "https, HTTP/2" ~https:true [ `Http1; `Http2 ])
