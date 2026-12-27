(* A slow, stopped or cut peer: see scenarios.ml. *)

open Httpc_test_support
module C = Httpc.Client

let ( let* ) = Lwt.bind

module Test = Scenarios.Make (struct
  module Client = Httpc_lwt
  module Server = Httpd_lwt

  let pause = Lwt_unix.sleep

  let client ~https:_ config =
    Httpc_lwt.create ~config
      ~tls:
        (C.Ocaml_tls
           (X509.Authenticator.chain_of_trust
              ~time:(fun () -> Some (Ptime_clock.now ()))
              [ Certs.ca ]))
      ()

  let server ~https config handler =
    let server =
      Httpd_lwt.create ~config
        ~on_error:(fun _ _ _ -> ())
        ?tls:
          (if https then
             Some
               (Result.get_ok
                  (Tls.Config.server
                     ~certificates:(`Single ([ Certs.cert ], Certs.key))
                     ()))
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
    let listening = Httpd_lwt.listen server sock in
    Lwt.return
      ( server,
        port,
        fun () ->
          let* () = listening in
          Lwt_unix.close sock )
end)

let () = Lwt_main.run (Test.run ())
