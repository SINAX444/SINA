# SINAX · Watch Party en el navegador

Una web (no una app nativa) para ver streaming **juntos y sincronizados** desde el navegador.
Creas una sala, compartes el enlace por Google/WhatsApp y todos ven lo mismo al mismo tiempo,
con chat en vivo.

## Cómo funciona

| Modo | Qué reproduce | Sincronización |
|------|----------------|----------------|
| **YouTube** | Cualquier video de YouTube | Sí, play/pausa/seek + corrección de deriva |
| **Link directo** | `.mp4`, `.webm`, `.m3u8` (HLS) | Sí, play/pausa/seek + corrección de deriva |
| **Compartir pantalla** | Netflix, Disney+, Prime, cualquier plataforma | WebRTC en vivo (peer a peer) |

> **Importante:** plataformas como Netflix o Disney+ **bloquean** que su reproductor se incruste
> en otra web. Por eso el modo "Compartir pantalla": abres la plataforma en otra pestaña y la
> transmites a la sala. Es exactamente lo que hace Hearo con contenido protegido.

## Arquitectura

- **Sin backend propio ni API keys.** La sala, el chat y la sincronización viajan por MQTT sobre
  WebSocket usando el broker público de EMQX (`wss://broker.emqx.io:8084/mqtt`).
- **Video:** YouTube IFrame API para YouTube; `<video>` + `hls.js` para directos.
- **Pantalla:** WebRTC vía PeerJS (servidor de señalización público de PeerJS).
- **Presencia:** heartbeat cada 4 s; los participantes inactivos se limpian a los 14 s.
- **Anfitrión:** el participante más antiguo de la sala. Envía un *tick* cada 4 s para corregir
  la deriva de los demás (> 1.2 s) y manda el estado a quien entra tarde.

## Estructura

```
index.html      Estructura: lobby, sala, reproductor, chat
css/styles.css  Diseño oscuro, mobile-first
js/app.js       Salas, sync, YouTube, HLS, WebRTC, chat
tests/          Pruebas E2E con Playwright (dos usuarios reales)
```

## Uso local

```bash
python3 -m http.server 8090
# abre http://localhost:8090
```

Debe servirse por HTTP/HTTPS (no `file://`) porque usa cámara/pantalla y WebSocket.

## Pruebas

```bash
pip install playwright && playwright install chromium
python3 tests/test_e2e.py
```

Resultados de la última ejecución:

- Deriva entre dos usuarios: **0.01 – 0.06 s**
- Chat entregado en la sala: **sí**
- Pausa de un invitado detiene al anfitrión: **sí**
- Invitado tardío recibe el video en curso: **sí** (deriva ~0.8 s)

## Notas

- El audio de una pestaña compartida depende de "compartir audio de la pestaña" en el diálogo del
  navegador (Chrome/Edge lo permiten; Safari es más limitado).
- En iOS, `getDisplayMedia` no está disponible: usa YouTube o link directo.
- El broker público de EMQX es para demo. Para producción, cambia la URL por tu propio broker
  (EMQX, HiveMQ, Mosquitto) o por Firestore/Supabase.
