(* Descriptors, threads and memory: see leaks.ml. *)

open Httpc_test_support
module C = Httpc.Client
module Check = Leaks.Make (Httpc_eio) (Httpd_eio)

let listener ~sw net =
  let sock =
    Eio.Net.listen ~sw ~backlog:16 ~reuse_addr:true net
      (`Tcp (Eio.Net.Ipaddr.V4.loopback, 0))
  in
  match Eio.Net.listening_addr sock with
  | `Tcp (_, port) -> (sock, port)
  | _ -> assert false

(* A port where nothing listens. *)
let unused_port net = Eio.Switch.run (fun sw -> snd (listener ~sw net))

let once ~https ~protocols ~net ~clock () =
  Eio.Switch.run @@ fun sw ->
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
    Httpd_eio.create ?tls ~sw ~clock ~on_error:(fun _ _ _ -> ()) Check.handler
  in
  let sock, port = listener ~sw net in
  let listening =
    Eio.Fiber.fork_promise ~sw (fun () -> Httpd_eio.listen server sock)
  in
  let unused = unused_port net in
  let authenticator =
    X509.Authenticator.chain_of_trust
      ~time:(fun () -> Some (Ptime_clock.now ()))
      [ Certs.ca ]
  in
  let client =
    Httpc_eio.create ~tls:(C.Ocaml_tls authenticator)
      ~config:{ C.default_config with protocols }
      ~sw ~net ~clock ()
  in
  let url scheme port = Printf.sprintf "%s://127.0.0.1:%d" scheme port in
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
      ];
  Httpc_eio.close client;
  Httpd_eio.close server;
  Eio.Promise.await_exn listening

let () =
  Eio_main.run @@ fun env ->
  let net = Eio.Stdenv.net env and clock = Eio.Stdenv.clock env in
  let check label ~https protocols =
    Check.check label ~pause:(Eio.Time.sleep clock)
      (once ~https ~protocols ~net ~clock)
  in
  check "HTTP/1.1" ~https:false [ `Http1 ];
  check "HTTP/2 in clear" ~https:false [ `Http2_cleartext ];
  check "https, HTTP/1.1" ~https:true [ `Http1 ];
  check "https, HTTP/2" ~https:true [ `Http1; `Http2 ]
