# hundir_la_floteitor_relay

Servidor WebSocket de relay (muy simple) para *Hundir la floteitor*.

Empareja 2 clientes por sala y reenvía los mensajes (binarios/texto) entre ellos. No interpreta el contenido del juego.

## Protocolo

- Endpoint: `ws(s)://HOST/ws/{room}?next=2`
- Al conectar:
  - si eres el primero: el servidor envía `{"type":"waiting"}`
  - cuando llega el segundo: el servidor envía `{"type":"matched"}` a ambos
- Durante la partida: cualquier frame `Binary`/`Text` recibido se reenvía al otro jugador tal cual.
- Si un jugador se va: el servidor envía `{"type":"peer_left"}` al que queda.
- Salud: `GET /` -> `ok`

El cliente del juego debe tratar los frames de texto que sean JSON `type=...` como control, y el resto (binarios con el payload del juego) como mensajes de juego.

## Ejecutar en local

```bash
cargo run
# escucha en 0.0.0.0:8080 (o PORT)
```

Prueba rápida con websocat (dos terminales):

```bash
websocat 'ws://127.0.0.1:8080/ws/test?next=2'
```

## Despliegue en Fly

```bash
fly launch --no-deploy   # o fly apps create
fly deploy
```

Notas:
- `fly.toml` deja `min_machines_running = 1` para evitar cold start al conectar.
- El juego (itch.io, HTTPS) debe conectarse por `wss://<app>.fly.dev/ws/<sala>?next=2`.
