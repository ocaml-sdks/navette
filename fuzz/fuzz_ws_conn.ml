(* Navette_ws's connections, over httpc and httpd on the virtual runner: after
   the opening handshake, the peer sends the input's bytes. The program sends
   each message back as it comes.
   Byte 0 selects:
   - bit 0: the side under test, the client or the server;
   - bits 1..2: how the bytes come: at once, together with the end of the
     handshake; in two pieces, cut where byte 1 says; or one at a time;
   - bit 3: whether pings are answered;
   - bit 4: what the peer does next: it closes its side, or says nothing more,
     and the keep-alive's Ping gets no answer.
   Whatever the bytes, a model of RFC 6455 (below) says what must come out: the
   messages, how the connection ends, and all that the peer gets, to the
   frame. No connection or timer is left. *)

open Httpc_test_support
module C = Httpc.Client.Make (Vrun)
module S = Httpd.Server.Make (Vrun)
module Ws_client = Navette_ws.Client.Make (C)
module Ws_server = Navette_ws.Server.Make (S)
module Frame = Navette_ws.Frame

let ( let* ) = Vrun.bind
let return = Vrun.return
let current = Fuzz_main.current

let abort fmt =
  Printf.ksprintf
    (fun m ->
      prerr_endline m;
      if !current <> "" then prerr_endline ("in " ^ !current);
      flush stderr;
      Unix.kill (Unix.getpid ()) Sys.sigabrt;
      exit 3)
    fmt

let max_message = 1000

type ending =
  | Normal  (** the peer's Close *)
  | Broke of [ `Protocol | `Utf8 | `Too_big ]
  | Cut  (** the end of the connection *)
  | Silent  (** no answer to a Ping *)

let ending_to_string = function
  | Normal -> "closed"
  | Broke `Protocol -> "protocol error"
  | Broke `Utf8 -> "invalid UTF-8"
  | Broke `Too_big -> "too big"
  | Cut -> "cut"
  | Silent -> "silent"

let broke = function
  | `Protocol_error _ -> `Protocol
  | `Invalid_utf8 -> `Utf8
  | `Message_too_big -> `Too_big

let code = function
  | `Protocol -> Navette_ws.Close_code.protocol_error
  | `Utf8 -> Navette_ws.Close_code.invalid_payload
  | `Too_big -> Navette_ws.Close_code.message_too_big

(* What a connection gives to the program and to the peer. *)
type outcome = {
  messages : Navette_ws.message list;
  sent : Frame.t list;
  ending : ending;
}

let frame opcode payload : Frame.t = { fin = true; opcode; payload }

(* The payload of a Close frame that says [code]. *)
let close_payload = function
  | None -> ""
  | Some code ->
      let b = Bytes.create 2 in
      Bytes.set_uint16_be b 0 code;
      Bytes.to_string b

(* The model. [Frame.Parser], which fuzz_ws checks, reads the frames. *)
let expected ~mode ~pongs ~eof input =
  let p = Frame.Parser.create ~mode in
  let messages = ref [] and sent = ref [] in
  let answer f = sent := f :: !sent in
  let finish ending =
    { messages = List.rev !messages; sent = List.rev !sent; ending }
  in
  let fail e =
    answer (frame Close (close_payload (Some (code e))));
    finish (Broke e)
  in
  (* A message whose end has not come: its kind, what came, and how many
     empty pieces in a row. *)
  let rec go off partial =
    let had = match partial with None -> "" | Some (_, s, _) -> s in
    let consumed, event =
      Frame.Parser.step_string p
        ~max_data_len:(max_message - String.length had)
        input ~off
        ~len:(String.length input - off)
    in
    let off = off + consumed in
    let whole text s =
      if text && not (String.is_valid_utf_8 s) then fail `Utf8
      else (
        messages :=
          (if text then Navette_ws.Text s else Navette_ws.Binary s) :: !messages;
        answer (frame (if text then Text else Binary) s);
        go off None)
    in
    match event with
    | `Need_input ->
        if eof then finish Cut
        else (
          answer (frame Ping "");
          finish Silent)
    | `Error e -> fail (broke e)
    | `Frame { opcode = Ping; payload; _ } ->
        if pongs then answer (frame Pong payload);
        go off partial
    | `Frame { opcode = Pong; _ } -> go off partial
    | `Frame { opcode = Close; payload; _ } -> (
        match Frame.decode_close_payload payload with
        | Error e -> fail (broke e)
        | Ok reason ->
            answer (frame Close (close_payload (Option.map fst reason)));
            finish Normal)
    | `Frame { opcode = (Text | Binary) as kind; fin; payload } ->
        if partial <> None then fail `Protocol
        else if fin then whole (kind = Text) payload
        else go off (Some (kind = Text, payload, 0))
    | `Frame { opcode = Continuation; fin; payload } -> (
        match partial with
        | None -> fail `Protocol
        | Some (text, s, _) when fin -> whole text (s ^ payload)
        | Some (_, _, 1024) when payload = "" -> fail `Protocol
        | Some (text, s, empty) ->
            go off
              (Some (text, s ^ payload, if payload = "" then empty + 1 else 0)))
  in
  go 0 None

(* The frames that the peer got, which has the other mode. *)
let frames ~mode s =
  let p = Frame.Parser.create ~mode in
  let rec go off acc =
    let consumed, event =
      Frame.Parser.step_string p s ~off ~len:(String.length s - off)
    in
    match event with
    | `Need_input ->
        (* No frame is cut: a parser that has the start of one would not take
           this one. *)
        let probe =
          Frame.encode
            ~mask:(if mode = `Server then Some "mask" else None)
            (frame Ping "probe")
        in
        (match
           Frame.Parser.step_string p probe ~off:0 ~len:(String.length probe)
         with
        | n, `Frame { opcode = Ping; payload = "probe"; _ }
          when n = String.length probe ->
            ()
        | _ -> abort "the peer got a part of a frame");
        List.rev acc
    | `Frame f -> go (off + consumed) (f :: acc)
    | `Error e ->
        abort "the peer got a wrong frame: %s"
          (match e with
          | `Protocol_error m -> m
          | `Invalid_utf8 -> "UTF-8"
          | `Message_too_big -> "too big")
  in
  go 0 []

(* After the head of the request, or of the 101. *)
let after_head s =
  let rec find i =
    if i + 4 > String.length s then abort "no end of the handshake's head"
    else if String.sub s i 4 = "\r\n\r\n" then i + 4
    else find (i + 1)
  in
  let i = find 0 in
  (String.sub s 0 i, String.sub s i (String.length s - i))

let feed (pipe : Vrun.pipe) ~eof pieces =
  List.iteri
    (fun i s ->
      Vrun.after (float i *. 1e-6) (fun () -> Buffer.add_string pipe.data s))
    pieces;
  if eof then
    Vrun.after (float (List.length pieces) *. 1e-6) (fun () -> pipe.eof <- true)

(* Waits until [feed] is over: a connection may end before. *)
let fed pieces =
  Vrun.wait (fun k ->
      Vrun.after (float (List.length pieces + 1) *. 1e-6) k;
      ignore)

let pipe () : Vrun.pipe = { data = Buffer.create 64; eof = false; gone = false }

let config ~pongs =
  {
    Navette_ws.default_config with
    max_message;
    auto_pong = pongs;
    ping_interval = Some 10.;
    ping_timeout = Some 5.;
  }

let first head = function [] -> [ head ] | x :: rest -> (head ^ x) :: rest

(* Runs one side: what the program got, and what the peer got. *)
let run ~client ~pongs ~eof pieces =
  Vrun.reset ();
  Vrun.pipe_capacity := 1024 * 1024;
  let messages = ref [] and ending = ref None in
  let ended r =
    if !ending <> None then abort "two ends";
    ending := Some r
  in
  (* [receive] and [send] of either side. *)
  let echo receive send =
    let rec loop () =
      let* r = receive () in
      match r with
      | Ok (Some m) ->
          messages := m :: !messages;
          let* r = send m in
          if Result.is_error r then abort "a message is not sent";
          loop ()
      | Ok None ->
          ended Normal;
          return Normal
      | Error (#Navette_ws.protocol_error as e) ->
          ended (Broke (broke e));
          return (Broke (broke e))
      | Error `Closed ->
          ended Cut;
          return Cut
      | Error `Timeout ->
          ended Silent;
          return Silent
      | Error (`Http _ | `Handshake _) -> abort "another error"
    in
    let* first = loop () in
    (* It says the same thing the next time. *)
    let* again = receive () in
    let same =
      match (first, again) with
      | Normal, Ok None | Cut, Error `Closed | Silent, Error `Timeout -> true
      | Broke e, Error (#Navette_ws.protocol_error as e') -> e = broke e'
      | _ -> false
    in
    if not same then abort "another end the second time";
    return ()
  in
  let to_peer = ref (pipe ()) in
  Vrun.run ~max_time:200. (fun () ->
      if client then (
        (Vrun.hosts :=
           fun _ ->
             Vrun.Pipe
               (fun s ->
                 let up, down = Option.get s.link in
                 to_peer := up;
                 Vrun.after 0.001 (fun () ->
                     let head, _ = after_head (Buffer.contents up.data) in
                     let key =
                       List.find_map
                         (fun l ->
                           match String.index_opt l ':' with
                           | Some i
                             when String.lowercase_ascii (String.sub l 0 i)
                                  = "sec-websocket-key" ->
                               Some
                                 (String.trim
                                    (String.sub l (i + 1)
                                       (String.length l - i - 1)))
                           | _ -> None)
                         (String.split_on_char '\n' head)
                     in
                     let accept =
                       Navette_ws.Handshake.accept_key (Option.get key)
                     in
                     feed down ~eof
                       (first
                          (Printf.sprintf
                             "HTTP/1.1 101 Switching Protocols\r\n\
                              Upgrade: websocket\r\n\
                              Connection: Upgrade\r\n\
                              Sec-WebSocket-Accept: %s\r\n\
                              \r\n"
                             accept)
                          pieces))));
        let c = C.create ~tls:No_tls () in
        let* r =
          Ws_client.connect c ~config:(config ~pongs)
            ~rng:(fun n -> String.make n 'k')
            "ws://localhost/"
        in
        match r with
        | Ok (`Connected ws) ->
            let* () =
              echo
                (fun () -> Ws_client.receive ws)
                (fun m -> Ws_client.send ws m)
            in
            Vrun.settle ();
            if C.connections c > 0 then abort "a connection of the client left";
            let* () = fed pieces in
            C.close c;
            return ()
        | Ok (`Rejected _) -> abort "rejected"
        | Error e -> abort "not connected: %s" (Ws_client.error_to_string e))
      else
        let server =
          S.create
            ~on_error:(fun _ e _ -> abort "on_error: %s" (Printexc.to_string e))
            ()
            (fun req ->
              return
                (Ws_server.upgrade ~config:(config ~pongs) req (fun ws ->
                     echo
                       (fun () ->
                         Vrun.bind (Ws_server.receive ws) (fun r ->
                             return
                               (match r with
                               | Ok _ as r -> r
                               | Error (`Http _) -> abort "an HTTP error"
                               | Error
                                   (( `Closed | `Timeout
                                    | #Navette_ws.protocol_error ) as e) ->
                                   Error e)))
                       (fun m -> Ws_server.send ws m))))
        in
        let up = pipe () and down = pipe () in
        to_peer := down;
        feed up ~eof
          (first
             "GET / HTTP/1.1\r\n\
              Host: localhost\r\n\
              Upgrade: websocket\r\n\
              Connection: Upgrade\r\n\
              Sec-WebSocket-Version: 13\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              \r\n"
             pieces);
        let* () =
          S.serve server
            {
              server = Server.raw ignore;
              closed = false;
              link = Some (up, down);
            }
        in
        if S.connections server > 0 then abort "a connection of the server left";
        let* () = fed pieces in
        return ());
  Vrun.settle ();
  if !Vrun.timers <> [] then abort "%d timers left" (List.length !Vrun.timers);
  let _, bytes = after_head (Buffer.contents !to_peer.data) in
  {
    messages = List.rev !messages;
    sent = frames ~mode:(if client then `Server else `Client) bytes;
    ending =
      (match !ending with
      | Some e -> e
      | None -> abort "the program never ends");
  }

let show r =
  Printf.sprintf "%s; %d messages; sent %s"
    (ending_to_string r.ending)
    (List.length r.messages)
    (String.concat ", "
       (List.map
          (fun (f : Frame.t) ->
            Printf.sprintf "%s %S" (Frame.opcode_to_string f.opcode) f.payload)
          r.sent))

let check input =
  let n = String.length input in
  if n >= 2 && n <= 20_000 then
    let flags = Char.code input.[0] in
    let data = String.sub input 2 (n - 2) in
    let m = n - 2 in
    let client = flags land 1 = 0 in
    let pongs = flags land 8 = 0 and eof = flags land 16 = 0 in
    let pieces =
      match (flags lsr 1) land 3 with
      | 1 when m > 1 ->
          let k = max 1 (Char.code input.[1] * m / 256) in
          [ String.sub data 0 k; String.sub data k (m - k) ]
      | 2 when m <= 2000 -> "" :: List.init m (fun i -> String.make 1 data.[i])
      | 3 -> [ ""; data ]
      | _ -> [ data ]
    in
    let mode = if client then `Client else `Server in
    let expected = expected ~mode ~pongs ~eof data in
    match run ~client ~pongs ~eof pieces with
    | got ->
        if got <> expected then
          abort "%s\ninstead of\n%s" (show got) (show expected)
    | exception e -> abort "exception %s" (Printexc.to_string e)

let () = Fuzz_main.run check
