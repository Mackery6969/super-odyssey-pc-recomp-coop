# Online co-op (in progress)

Online co-op built into the port: the players share a room, and each sees the others in the kingdom they are in. This
is separate from [SMOO-Plus](smoo-plus.md) (a mod, on servers) and from [two-player Cappy](TWO-PLAYER-CAPPY.md) (one PC).

**So far**: players connect and exchange where their Mario is. **Nothing is drawn yet**: the others are only lines in
the log. It is off unless asked for, and then opens no socket and starts no thread.

## Trying it

Environment variables, read at the start:

| Variable | |
| --- | --- |
| `ODYSSEY_COOP_HOST=1` | host a room on UDP port 7778 (or `=<port>`) |
| `ODYSSEY_COOP_JOIN=<address[:port]>` | join one (`127.0.0.1` for a second copy on the same PC; IPv6: `[address]:port`) |
| `ODYSSEY_COOP_PASSWORD` | the room's password, if any |
| `ODYSSEY_COOP_NAME` | another name than Settings' player name |

Lines with `[coop]` in the log say who joined or left and, every two seconds, where the others in your stage are. Over
the internet the host's UDP port has to be forwarded; a local network needs nothing. Everyone needs the same version of
the port and of the game. It doesn't start together with SMOO-Plus. Traffic isn't encrypted: play with people you trust.

## How it works

- Each game simulates its own Mario and sends a snapshot of him (30 a second moving, 10 standing still); nothing is in
  lockstep. The others are shown 100 ms in the past, between two snapshots, so a lost one doesn't show.
- The host is player 0. Joiners talk to the host alone, which passes their snapshots to the players in the same stage.
- `runtime/coop/net/`: UDP with unreliable, reliable and ordered channels; also STUN and TURN for joining without an
  open port, not used yet.
- `runtime/coop/session.*`: the room. `snapshot.*`: what is sent of Mario. `coop.h`: the C side's way in.
- `runtime/hle/odyssey_online.c`: the game's side. Mario's pose is read after `PlayerActorHakoniwa::movement`.

`make -j2 test-coop` tests all of it but the last, without the game, on 127.0.0.1.

`runtime/coop` comes from Nebula Co-Op (GPLv3), by its author, who put these files under this project's MIT license.

## Not there yet

A second Mario on the screen, his animation, Cappy, costumes and captures; the scenario (two players in one stage at
different points of the story count as together); Host and Join in the menu; room codes; shared moons and enemies.
