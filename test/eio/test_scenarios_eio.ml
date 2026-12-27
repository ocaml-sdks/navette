(* A slow, stopped or cut peer: see scenarios.ml. *)

open Httpc_test_support
module C = Httpc.Client

let () =
  Eio_main.run @@ fun env ->
  let net = Eio.Stdenv.net env and clock = Eio.Stdenv.clock env in
  Eio.Switch.run @@ fun sw ->
  let module Test = Scenarios.Make (struct
    module Client = Httpc_eio
    module Server = Httpd_eio

    let pause = Eio.Time.sleep clock

    let client ~https:_ config =
      Httpc_eio.create ~sw ~net ~clock ~config
        ~tls:
          (C.Ocaml_tls
             (X509.Authenticator.chain_of_trust
                ~time:(fun () -> Some (Ptime_clock.now ()))
                [ Certs.ca ]))
        ()

    let server ~https config handler =
      let server =
        Httpd_eio.create ~sw ~clock ~config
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
      let ready, set_ready = Eio.Promise.create () in
      let stopped =
        Eio.Fiber.fork_promise ~sw (fun () ->
            Eio.Switch.run (fun sw ->
                let sock =
                  Eio.Net.listen ~sw ~backlog:16 ~reuse_addr:true net
                    (`Tcp (Eio.Net.Ipaddr.V4.loopback, 0))
                in
                (match Eio.Net.listening_addr sock with
                | `Tcp (_, port) -> Eio.Promise.resolve set_ready port
                | _ -> assert false);
                Httpd_eio.listen server sock))
      in
      (server, Eio.Promise.await ready, fun () -> Eio.Promise.await_exn stopped)
  end) in
  Test.run ()
