(* What depends on the system in the tests that open sockets. *)

(* The tests make [accept] fail for a time with a UDP socket. Most systems then
   give EOPNOTSUPP. FreeBSD gives EINVAL, which is also what a socket that no
   longer listens gives: the server is right to stop, and the test does not
   apply. *)
let udp_looks_closed =
  lazy
    (let udp = Unix.socket ~cloexec:true Unix.PF_INET Unix.SOCK_DGRAM 0 in
     Unix.set_nonblock udp;
     Fun.protect
       ~finally:(fun () -> Unix.close udp)
       (fun () ->
         match Unix.accept ~cloexec:true udp with
         | s, _ ->
             Unix.close s;
             false
         | exception Unix.Unix_error (EINVAL, _, _) -> true
         | exception Unix.Unix_error _ -> false))
