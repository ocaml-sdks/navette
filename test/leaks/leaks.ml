(* Whether a driver gives back what it takes: clients and servers are made,
   exchange requests that end in every way, and are closed, many times; then
   the process has no more descriptors, threads or memory in use than after the
   first few times. *)

(* The entries of a directory of the system that lists those of this process;
   none where there is no such directory. *)
let count dirs =
  match List.find_opt Sys.file_exists dirs with
  | Some dir -> ( try Array.length (Sys.readdir dir) with Sys_error _ -> 0)
  | None -> 0

let descriptors () = count [ "/proc/self/fd"; "/dev/fd" ]
let threads () = count [ "/proc/self/task" ]

(* A port where nothing listens. The socket stays bound to it, so that the system
   does not give the port to a test that runs at the same time, which would
   then get requests that are not its own. *)
let unused_port =
  lazy
    (let s = Unix.socket ~cloexec:true Unix.PF_INET Unix.SOCK_STREAM 0 in
     Unix.bind s (Unix.ADDR_INET (Unix.inet_addr_loopback, 0));
     match Unix.getsockname s with
     | Unix.ADDR_INET (_, port) -> port
     | Unix.ADDR_UNIX _ -> assert false)

let live_bytes () =
  Gc.compact ();
  (Gc.stat ()).live_words * (Sys.word_size / 8)

module Make (C : Httpc.Client.S) (S : Httpd.Server.S) = struct
  let ( let* ) = C.Io.bind
  let return = C.Io.return
  let print fmt = Printf.printf (fmt ^^ "\n%!")
  let piece = String.make 10_000 'x'
  let big = String.make 200_000 'x'

  let handler (r : S.request) =
    let text s = S.Io.return (S.response 200 (String s)) in
    match r.target with
    | "/slow" -> S.Io.bind (S.Io.sleep r 0.2) (fun () -> text "at last")
    | "/endless" ->
        S.Io.return
          (S.response 200
             (S.stream (fun () ->
                  S.Io.map (fun () -> Some piece) (S.Io.sleep r 0.002))))
    | "/midway" ->
        let n = ref 0 in
        S.Io.return
          (S.response 200
             (S.stream (fun () ->
                  incr n;
                  if !n > 3 then failwith "midway" else S.Io.return (Some piece))))
    | "/fails" -> failwith "the handler fails"
    | "/upload" ->
        S.Io.bind (S.Body.to_string r.body) (function
          | Ok s -> text (string_of_int (String.length s))
          | Error _ -> text "an upload that failed")
    | "/ignored" -> text "without the body"
    | _ -> text big

  (* What each request of a round gave, for the first round. *)
  let outcomes = ref None

  let note what r =
    match !outcomes with
    | None -> ()
    | Some l ->
        let r =
          match r with
          | Ok s -> s
          | Error (_ : Httpc.Client.error) -> "no response"
        in
        outcomes := Some ((what ^ ": " ^ r) :: l)

  let whole (resp : C.response) =
    let* b = C.Body.to_string resp.body in
    return
      (Ok
         (match b with
         | Ok b -> Printf.sprintf "%d, %d bytes" resp.status (String.length b)
         | Error _ -> Printf.sprintf "%d, a body cut" resp.status))

  (* One request after the other, on [client]: to [base], the server, and to
     [others], URLs where nothing answers as the client expects, each with the
     time that it has. What is printed does not depend on the speed of the
     machine, nor on how the system refuses a connection. *)
  let round client ~base ~others =
    let get what ?total_timeout ?body ?(meth = `GET) ?(read = whole) url =
      let* r = C.with_response client ?total_timeout ?body meth url read in
      note what r;
      return ()
    in
    let* () = get "whole" (base ^ "/") in
    let* () =
      get "aborted" (base ^ "/") ~read:(fun resp ->
          C.Body.abort resp.body;
          return (Ok "aborted"))
    in
    let* () = get "left" (base ^ "/") ~read:(fun _ -> return (Ok "left")) in
    let* () = get "too slow" ~total_timeout:0.02 (base ^ "/slow") in
    let* () =
      (* Before the headers, if the machine is slow, or in the body. *)
      let* (_ : (unit, _) result) =
        C.with_response client ~total_timeout:0.03 `GET (base ^ "/endless")
          (fun resp -> C.Io.map (fun _ -> Ok ()) (C.Body.to_string resp.body))
      in
      return ()
    in
    let* () =
      let* r =
        C.Io.with_timeout client 0.02 (fun () ->
            get "cancelled" (base ^ "/slow"))
      in
      note "cancelled" (Ok (match r with `Timeout -> "yes" | `Ok () -> "no"));
      return ()
    in
    let* () =
      let* r =
        C.Io.with_timeout client 0.03 (fun () ->
            get "cancelled in the body" (base ^ "/endless"))
      in
      note "cancelled in the body"
        (Ok (match r with `Timeout -> "yes" | `Ok () -> "no"));
      return ()
    in
    let* () = get "midway" (base ^ "/midway") in
    let* () = get "a handler that fails" (base ^ "/fails") in
    let* () = get "upload" ~meth:`POST ~body:(String big) (base ^ "/upload") in
    let* () =
      let n = ref 0 in
      get "upload that fails" ~meth:`POST (base ^ "/upload")
        ~body:
          (C.stream (fun () ->
               incr n;
               if !n > 3 then C.Io.fail (Failure "the stream fails")
               else return (Some piece)))
    in
    let* () =
      get "upload not read" ~meth:`POST ~body:(String big) (base ^ "/ignored")
    in
    let rec go = function
      | [] -> return ()
      | (what, total_timeout, url) :: l ->
          let* () = get what ?total_timeout url in
          go l
    in
    go others

  let warm_up = 5
  let times = 20

  (* [f] makes a client and a server, runs {!round}, and closes them. *)
  let check label ~pause f =
    print "== %s" label;
    let rec repeat n =
      if n = 0 then return ()
      else
        let* () = f () in
        repeat (n - 1)
    in
    outcomes := Some [];
    let* () = f () in
    List.iter (print "%s") (List.rev (Option.get !outcomes));
    outcomes := None;
    let* () = repeat (warm_up - 1) in
    (* What closes in the background has some time. Lwt's own engine drops a
       cancelled timer once those due before it are gone, such as that of the
       first pause: hence the second. *)
    let rest () =
      let* () = pause 0.3 in
      pause 0.01
    in
    let* () = rest () in
    let fds = descriptors () and tasks = threads () in
    let bytes = live_bytes () in
    let* () = repeat times in
    let rec settle n =
      if n = 0 || descriptors () <= fds then return ()
      else
        let* () = pause 0.1 in
        settle (n - 1)
    in
    let* () = settle 50 in
    let* () = rest () in
    let more = descriptors () - fds in
    if more <= 0 then print "no descriptor left"
    else print "%d more descriptors after %d times" more times;
    (* A pool of threads may still grow a little, more on a slow machine. *)
    let more = threads () - tasks in
    if more < times / 2 then print "no thread left"
    else print "%d more threads after %d times" more times;
    let rec kept n =
      let each = (live_bytes () - bytes) / times in
      if each < 500 || n = 0 then return each
      else
        (* A connection may still be closing. *)
        let* () = rest () in
        kept (n - 1)
    in
    let* each = kept 10 in
    if each < 500 then print "nothing kept in memory"
    else print "%d bytes kept each time" each;
    return ()
end
