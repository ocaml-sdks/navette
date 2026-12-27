(* A slow, stopped or cut peer: see scenarios.ml. *)

open Httpc_test_support
module C = Httpc.Client
module Deferred = Async_kernel.Deferred
module Socket = Async_unix.Unix.Socket

module Test = Scenarios.Make (struct
  module Client = Httpc_async
  module Server = Httpd_async

  let pause d = Async_kernel.Clock_ns.after (Core.Time_ns.Span.of_sec d)

  let client ~https:_ config =
    Httpc_async.create ~config
      ~tls:
        (C.Ocaml_tls
           (X509.Authenticator.chain_of_trust
              ~time:(fun () -> Some (Ptime_clock.now ()))
              [ Certs.ca ]))
      ()

  let server ~https config handler =
    let server =
      Httpd_async.create ~config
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
    let sock =
      Socket.create Socket.Type.tcp |> fun s ->
      Socket.bind_inet s
        (Socket.Address.Inet.create Async_unix.Unix.Inet_addr.localhost ~port:0)
      |> Socket.listen ~backlog:16
    in
    let port = Socket.Address.Inet.port (Socket.getsockname sock) in
    let listening = Httpd_async.listen server sock in
    Deferred.return
      ( server,
        port,
        fun () ->
          Deferred.bind listening ~f:(fun () ->
              Async_unix.Fd.close (Socket.fd sock)) )
end)

let () = Async_unix.Thread_safe.block_on_async_exn Test.run
