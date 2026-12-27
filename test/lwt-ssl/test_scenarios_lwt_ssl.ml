(* A slow, stopped or cut peer: see scenarios.ml. *)

open Httpc_test_support
module C = Httpc.Client

let ca_file =
  let file = Filename.temp_file "scenarios" ".pem" in
  at_exit (fun () -> Sys.remove file);
  Out_channel.with_open_bin file (fun oc ->
      output_string oc (X509.Certificate.encode_pem Certs.ca));
  file

let ( let* ) = Lwt.bind

module Test = Scenarios.Make (struct
  module Client = Httpc_lwt_ssl
  module Server = Httpd_lwt_ssl

  let pause = Lwt_unix.sleep

  let client ~https:_ config =
    Httpc_lwt_ssl.create ~config ~context:(Httpc_lwt_ssl.context ~ca_file ()) ()

  let server ~https config handler =
    let server =
      Httpd_lwt_ssl.create ~config
        ~on_error:(fun _ _ _ -> ())
        ?context:
          (if https then
             Some
               (Httpd_lwt_ssl.context
                  ~certificate:([ Certs.cert ], Certs.key)
                  ())
           else None)
        handler
    in
    let sock = Lwt_unix.socket ~cloexec:true PF_INET SOCK_STREAM 0 in
    let* () = Lwt_unix.bind sock (ADDR_INET (Unix.inet_addr_loopback, 0)) in
    Lwt_unix.listen sock 16;
    let port =
      match Lwt_unix.getsockname sock with
      | ADDR_INET (_, port) -> port
      | ADDR_UNIX _ -> assert false
    in
    let listening = Httpd_lwt_ssl.listen server sock in
    Lwt.return
      ( server,
        port,
        fun () ->
          let* () = listening in
          Lwt_unix.close sock )
end)

let () = Lwt_main.run (Test.run ())
