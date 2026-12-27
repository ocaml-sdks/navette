(* The simulated time, in place of the system's: in seconds. *)
let now : (unit -> float) ref = ref (fun () -> 0.)
let last = ref 0.

(* As with a real clock, some time passes between two readings. The simulated
   one counts whole nanoseconds: a wait for less would not move it, and what
   reads the time, and waits for the rest, would do so for ever. *)
let elapsed () =
  last := Float.max (!now () *. 1e9) (!last +. 1.);
  Option.get (Mtime.Span.of_float_ns !last)

let reset f =
  now := f;
  last := 0.
