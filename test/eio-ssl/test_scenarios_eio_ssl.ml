(* A slow, stopped or cut peer: see scenarios.ml. *)

open Httpc_test_support
module C = Httpc.Client

let ca_file =
  let file = Filename.temp_file "scenarios" ".pem" in
  at_exit (fun () -> Sys.remove file);
  Out_channel.with_open_bin file (fun oc ->
      output_string oc (X509.Certificate.encode_pem Certs.ca));
  file

let () =
  Eio_main.run @@ fun env ->
  let net = Eio.Stdenv.net env and clock = Eio.Stdenv.clock env in
  Eio.Switch.run @@ fun sw ->
  let module Test = Scenarios.Make (struct
    module Client = Httpc_eio_ssl
    module Server = Httpd_eio_ssl

    let pause = Eio.Time.sleep clock

    let client ~https:_ config =
      Httpc_eio_ssl.create ~sw ~net ~clock ~config
        ~context:(Httpc_eio_ssl.context ~ca_file ())
        ()

    let server ~https config handler =
      let server =
        Httpd_eio_ssl.create ~sw ~clock ~config
          ~on_error:(fun _ _ _ -> ())
          ?context:
            (if https then
               Some
                 (Httpd_eio_ssl.context
                    ~certificate:([ Certs.cert ], Certs.key)
                    ())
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
                Httpd_eio_ssl.listen server sock))
      in
      (server, Eio.Promise.await ready, fun () -> Eio.Promise.await_exn stopped)
  end) in
  Test.run ()
