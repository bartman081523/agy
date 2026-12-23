# Antigravity Connector — die OpenCode-App als Frontend für Antigravity

Der Connector lässt die **OpenCode App** (Handy/Desktop) Antigravity-Sessions
anzeigen und steuern — **ohne OpenCode installiert zu haben**, ohne Node, ohne
Bun. Er bedient den Wire-Contract der App direkt aus den Antigravity-Datenbanken,
mit Python-Standardbibliothek.

```
OpenCode App  ──HTTP/SSE──►  agy-connector  ──mode=ro──►  conversation_summaries.db
   (Handy)                    (Python)                      conversations/<id>.db
                                   │
                                   ├──► agy --print --output-format stream-json
                                   │       (service-first, ohne offene TUI)
                                   └──HTTP──►  weitere agy-connector im LAN
```

## Warum das überhaupt geht

Der Vertrag der App ist nicht OpenCode-spezifisch. Er ist:

> Sessions auflisten, die Nachrichten einer Session lesen, Events abonnieren.

Genau diese Daten hält Antigravity in seinen Konversations-Datenbanken. Der
Vertrag wurde **empirisch** aus einer laufenden opencode-Instanz gelesen
(`/openapi.json`, 171 Pfade) und gegen echte Antworten geprüft — nicht aus
TypeScript geraten.

## Starten

```bash
# Nur lokal, mit generiertem Passwort
agy-connector --print-password

# Im LAN erreichbar (Passwort ist Pflicht, sonst verweigert der Start)
agy-connector --host 0.0.0.0 --password 'mein-geheimnis'

# Mit Peer: eine andere Maschine mitfragen
agy-connector --peer http://192.0.2.96:47800#tablet --token http://192.0.2.96:47800=passwort
```

Der Dienst ist die primäre Instanz: er besitzt Queue, Ausführung und
Session-Zustand und arbeitet **ohne offene `agy-full`-TUI**. Ein Terminal ist
nur ein optionaler Client (siehe „Als Dienst betreiben“).

## Als Dienst betreiben (empfohlen)

Ein Connector, der nur so lange lebt wie ein Terminalfenster, ist für ein Handy
nutzlos: die App verbindet bei jedem Aufwachen neu, und jeder Versuch gegen
einen toten Port heißt „Server nicht erreichbar". Der Dienst hält einen Prozess
am Laufen, startet ihn nach einem Absturz neu und beim Login wieder.

`agy-connector.service` ist der eigenständige Besitzer der Konversationen:
Prompt-Queue, Agent-Ausführung (`agy --print`), Session-Bindung, Watcher und
Peer-Kontakte laufen im Dienst. Die OpenCode App spricht direkt mit ihm; eine
laufende `agy-full`-TUI ist **nicht** nötig. Ist eine TUI geöffnet, klinkt sie
sich nur über den lokalen UNIX-Socket (`tui_bridge`) ein und bleibt optional.

```bash
agy-connector service install --host 0.0.0.0 --port 47800
agy-connector service status
agy-connector service restart
agy-connector service uninstall
```

Zwei Mechanismen, je nach Maschine:

| Umgebung | Mechanismus | Datei |
| :--- | :--- | :--- |
| Desktop-Linux mit User-Bus | systemd-User-Unit, `Restart=always` | `~/.config/systemd/user/agy-connector.service` |
| Container, WSL, kein Bus | `setsid`-Prozess + PID-Datei | `~/.gemini/antigravity-cli/connector/connector.pid` |

Das Passwort steht **nicht** in der Unit — die ist weltlesbar. Es liegt in
`~/.gemini/antigravity-cli/connector/server.json` (0600), und die Unit startet
das Modul ohne `--password`. Ein Passwortwechsel ist damit ein Schreibvorgang,
kein Editieren einer Datei, die systemd besitzt.

Die Unit setzt auch `PATH` (`~/.local/bin:/usr/local/bin:/usr/bin:/bin`).
systemd startet mit `/usr/local/bin:/usr/bin:/var/lib/snapd/snap/bin`, dort
liegt `agy` nicht — ohne diese Zeile antwortet der Dienst auf `/api/info`
fehlerfrei, jeder Prompt scheitert aber mit `agy not found in PATH`. Der
Fehler ist unsichtbar, weil er nur im Worker-Thread auftritt; deshalb steht er
hier und in `tests/test_pairing.py::test_unit_makes_agy_findable`.

### Über `install.sh`

```bash
./install.sh --with-connector
./install.sh --with-connector --connector-host=0.0.0.0 --connector-port=47800
./install.sh --with-connector --connector-host 0.0.0.0 --connector-port 47800
```

Beide Schreibweisen (`--connector-host=H` und `--connector-host H`) werden
akzeptiert; fehlt der Wert, bricht das Skript mit Exit 2 ab. Ohne die Option
wird nichts am Dienst geändert; `--dry-run` zeigt nur, was passieren würde
(einschließlich Dienst-Installation und Pairing-Hinweis).

Der OpenCode-Go-Account spricht `http://127.0.0.1:8849`; `--with-connector`
installiert deshalb automatisch auch `opencode-go-proxy.service` (separat:
`--with-go-proxy`, Port via `--go-proxy-port` bzw. `OPENCODE_GO_PORT`,
Default 8849). Fehlt der Proxy, wiederholt `agy` `Model unavailable` und der
Connector zeigt nur das Fallback-Modell `deepseek-v4.1-flash` an. Der Proxy
liest den aktiven OAuth-Token aus `~/.local/share/opencode/opencode.db`
(`integration_id='opencode'`, `active=1`); auf Geräten ohne OpenCode muss diese
Zeile vorliegen.

## Koppeln (Pairing)

Der Weg, ein Gerät zu verbinden, ohne ein Passwort auf dem Handy zu tippen:

```bash
agy-connector pair
```

Das gibt einen Einmal-Link aus, 5 Minuten gültig:

```
  Open a link to connect. Links work once and expire in 5 minutes.

  http://192.0.2.21:47800/auth/connect/8Kj2-xQ...
```

Link auf dem Handy öffnen oder in der App einfügen — der Connector tauscht den
Code gegen ein **Session-Token**. Das Token ersetzt danach das Passwort überall:
Basic, Bearer, Cookie. Der Code wird beim Einlösen gelöscht, ein weitergegebener
Link ist also nicht wiederverwendbar.

Das Token ist `<Ablauf>.<HMAC>`, signiert mit einem Schlüssel aus dem Passwort.
Ein Passwortwechsel entwertet damit **alle** Tokens auf einmal.

In der App als Server `http://<host>:47800` eintragen, Benutzername beliebig,
Passwort wie gesetzt — oder den Pairing-Link nutzen.

### Mehrere Connector-Instanzen im LAN koppeln

Jede Instanz (PC, Tablet) läuft als eigener Dienst. Koppeln ohne Passwort-Kopie:

1. Zielinstanz erzeugt einen Einmal-Code: `POST /api/connector/peer/invite`
   (authentifiziert) → `{"code": "…", "expires_in": 300}`.
2. Die andere Instanz löst ihn ein: `POST /api/connector/peer/claim` mit
   `{"code": "…", "url": "http://192.0.2.96:47800", "name": "tablet"}`.
   Der Eintrag landet in `~/.gemini/antigravity-cli/connector/peers.json`
   (0600) und die Antwort enthält ein Session-Token für die Gegenrichtung.
3. `GET /api/connector/peers` listet Peers **ohne** Tokens/Secrets;
   `POST /api/connector/peer/reload` lädt `peers.json` neu.

Session-IDs des Peers sind qualifiziert: `ses_<peer>~<uuid>`. Listen, Lesen,
Prompt, Interrupt, Fork usw. werden für solche IDs transparent an den Peer
weitergeleitet (`X-Agy-Peer-Hop: 1` verhindert Schleifen). So lässt sich eine
auf dem PC laufende Konversation auf dem Tablet öffnen und dort fortsetzen.

## Endpunkte

| Methode | Pfad | Zweck |
| :--- | :--- | :--- |
| GET | `/api/info` | Version, Hostname, URLs, `paths.tmp` |
| GET | `/api/project` | Projekte (ein Projekt pro Workspace) — **die App ruft das bei jedem Verbinden** |
| GET | `/api/location` | Verzeichnis + Projekt, in dem die App arbeitet |
| GET | `/api/agent` | Agenten, verpackt als `{location, data}` |
| GET | `/api/config` | Leere Dokumentliste (die App nutzt dann ihre Defaults) |
| GET | `/api/session/active` | `{data:{ses_...: {type:"running"}}}` — live aktive Prompt-/TUI-Ausführungen |
| POST | `/api/experimental/session/<id>/wait` | Blockiert bis Session idle, antwortet `204 No Content` |
| GET | `/api/session` | Sessions, neueste zuerst (`limit`, `search`, `parentID=null`, `archived`); Suche progressiv 7d → 90d → 365d → alle; leere Antigravity-Konversationen (`step_count=0`, keine DB-Schritte, leerer Titel/Preview) werden ausgeblendet |
| POST | `/api/session` | Leere Session anlegen; erste Prompt-Ausführung bindet die neue Konversation |
| GET | `/api/session/<id>` | Eine Session; leere Antigravity-Konversationen (ohne Schritte und ohne lokale App-Session) antworten `404 SessionNotFoundError` |
| PATCH | `/api/session/<id>` | Titel/Archiv/Unarchive (204); Titel wird in `conversation_summaries`, `conversations_fts` und `raw_summary` gespiegelt |
| DELETE | `/api/session/<id>` | Nur lokal erzeugte Sessions |
| GET | `/api/session/<id>/message` | Turns einer Session |
| GET | `/api/session/<id>/message/<msg>` | Eine Nachricht |
| POST | `/api/session/<id>/prompt` | Queue + Ausführung im Dienst: bestehende Konversation (`--conversation`) oder bindet neu erzeugte; committet einen gestagten Revert vorher |
| GET | `/api/session/<id>/inbox` | Wartende Queue-Einträge der Session |
| POST | `/api/session/<id>/interrupt` | Bricht den aktiven Turn inkl. Prozessgruppe/Sub-Turns ab |
| GET | `/api/session/<id>/diff` | `{data:[]}` — keine Snapshots pro Turn |
| GET | `/api/session/<id>/permission` | `{data:[]}` |
| POST | `/api/session/<id>/revert/stage` | Prüft Message-Grenze; 404 `MessageNotFoundError`, 409 `SessionBusyError`; staged `{messageID, files:[]}` |
| POST | `/api/session/<id>/revert/commit` | Löscht Schritte ab Grenze inklusive physisch, aktualisiert Summary/FTS/Trajectory und sendet `session.revert.committed` (`data.to=messageID`) |
| DELETE | `/api/session/<id>/revert` | Redo: verwirft nur den gestagten Revert (204), löscht keine Schritte; 409 `SessionBusyError` bei laufender Session |
| POST | `/api/session/<id>/view` | 204 |
| POST | `/api/session/<id>/background` | 204 |
| POST | `/api/session/<id>/model` | 204 |
| POST | `/api/session/<id>/move` | 204 |
| GET | `/api/mcp` | `{location, data:[]}` — der Connector hat keine MCP-Server für die App |
| GET | `/api/form` | `{location, data:[]}` — **alle 2 s gepollt**, war der lauteste 404 |
| GET | `/api/model` | Ein Modell als Liste (`data:[…]`) |
| GET | `/api/model/default` | Dasselbe Modell als Einzelobjekt (`data:{…}`) |
| GET | `/api/command` | `{location, data:[]}` — keine Slash-Command-Registry |
| GET | `/api/shell` | `{location, data:[]}` — Prompts laufen über `agy` |
| GET | `/api/experimental/job` | `{location, data:[]}` — kein Job-Runner |
| POST | `/api/rpc/<plugin>/<method>` | 400 `RpcError` — Plugin-RPC gibt es hier nicht |
| GET | `/api/fs/list` | Verzeichnisliste unterhalb der Location |
| GET/HEAD | `/api/fs/read/<pfad>` | Streamt eine Datei (64-KiB-Chunks, kein 8-MiB-Limit) mit `Content-Type` (inkl. Video/Audio per Endung/Magic), `ETag`, `Last-Modified`, `Accept-Ranges: bytes`. Single-Range → 206 (`Content-Range`), unerfüllbar → 416 (`Content-Range: bytes */N`, `Cache-Control: private, no-store`), `If-None-Match` → 304, `If-Range` wird respektiert; Multi-Range/kaputte Range-Header → 200. Pfad bleibt auf `location.directory` beschränkt; **nur bei bloßem Basename ohne `/`** Fallback auf den Allow-List-Scratch `~/.gemini/antigravity-cli/brain/*/scratch` (Override `AGY_CONNECTOR_SCRATCH_ROOT`, `os.pathsep`-getrennt). |
| GET | `/api/fs/find` | Dateisuche per Name, bounded; ergänzt bei bloßem Suchbegriff absolute Treffer aus dem Allow-List-Scratch (`brain/*/scratch`), damit `file://`-Medienlinks außerhalb des Workspace auflösbar sind |
| POST | `/api/experimental/fs/write` | JSON (`{path, content, encoding}` → 204) **oder** Raw-Upload (`Content-Type: application/octet-stream`, Ziel `?path=` unterhalb `location` bzw. `paths.tmp`, z. B. `<tmp>/uploads/<uuid>/<name>` → 200 `{location, data:{path}}`); 403 außerhalb von Location/`tmp`, 413 > 512 MiB |
| GET/HEAD | `/api/experimental/media/<sha256>` | Gespeicherter Anhang-Blob aus dem Blob-Store; `ETag` + 304, `Accept-Ranges: bytes` mit Range/206/416 wie `fs/read`; Inline-`Content-Type` für `image/*` (außer SVG), `video/*` und `audio/*` (inkl. Magic-Erkennung für MP4/MOV/WebM/Ogg/WAV/MP3/FLAC), sonst `application/octet-stream`; CSP `default-src 'none'; img-src 'self'; media-src 'self'; sandbox` |
| GET | `/api/config/shell` | `[]` — Prompts laufen über `agy`, nicht über ein Terminal |
| GET | `/api/vcs`, `/api/vcs/status`, `/api/vcs/branch`, `/api/vcs/diff` | read-only `git` im Verzeichnis der Location |
| GET | `/api/permission/request` | `{location, data:[]}` |
| POST | `/api/location/reload` | 204 |
| PATCH | `/api/project/<id>` | Projekt-Echo (Namen liegen in Antigravitys Store) |
| GET | `/api/credential` | Gespeicherte Integration-Credentials |
| POST | `/api/credential` | Credential anlegen (409 bei doppelter ID) |
| POST | `/api/credential/<id>/activate` | 204 |
| PATCH | `/api/credential/<id>` | Label ändern (204) |
| DELETE | `/api/credential/<id>` | 204 |
| POST | `/api/pair` | Einmal-Code, 5 Minuten gültig |
| GET | `/auth/connect/<code>` | Code einlösen → `{token}` bzw. Cookie + Redirect |
| POST | `/api/connector/peer/invite` | LAN-Peer-Kopplung: Einmal-Code ausstellen |
| POST | `/api/connector/peer/claim` | Peer-Code einlösen und Peer speichern |
| GET | `/api/connector/peers` | Gekoppelte Peers (ohne Tokens/Secrets) |
| POST | `/api/connector/peer/reload` | Peer-Liste neu laden |
| GET | `/api/event` | SSE-Stream, beginnt mit `server.connected` |

Leere Antworten sind hier **keine Platzhalter**, sondern die Wahrheit: der
Connector führt zwar Prompts und Queue im Dienst aus und unterbricht per
Prozessgruppe, erzeugt aber keine Datei-Revert-Snapshots und keine
Permission-Rückfragen. Eine falsche Form wäre schlimmer als eine leere, weil
die App jede Antwort gegen ihr Schema prüft.

Auth: HTTP Basic (beliebiger Benutzername + Passwort), Bearer-Token oder
Session-Cookie — dieselben drei, die die App ohnehin sendet.

## Prompts laufen im Dienst — bestehend oder neu gebunden

`POST /api/session/<id>/prompt` läuft vollständig im `agy-connector`-Dienst;
eine offene TUI ist dafür nicht erforderlich (eine verbundene TUI wird über
den UNIX-Socket `tui_bridge` mitgenommen). Der Worker ruft bei **bestehenden**
Konversationen

    agy --conversation <conversation-id> --print <text> --output-format stream-json

auf, damit der Turn dort landet, wo der Nutzer ihn erwartet: in Antigravitys
eigener History. Bei einer **neu in der App angelegten** Session
(`POST /api/session`) existiert noch keine Antigravity-DB; dann bleibt
`--conversation` beim ersten Prompt weg, `agy` legt eine neue Konversation an,
und der Connector bindet die zurückgemeldete/erkannte Conversation-ID dauerhaft
an die stabile App-Session-ID (`ses_…`) — auch Queue-Einträge wandern mit.
Folge-Prompts gehen wieder mit `--conversation`. Liefert `agy` keine DB (z. B.
Fehler oder älterer CLI), bleibt der Turn als Fallback-Transkript im
`connector-meta.json` erhalten, damit die Konversation sichtbar und forkbar
bleibt.

Die App erzeugt beim Anlegen ihre eigene OpenCode-Session-ID
(`ses_<12hex><14base62>`, keine UUID) und schickt sie als `id` mit. Solange
noch keine Conversation gebunden ist, adressiert der Connector diese Session
über einen lokalen Platzhalter-Schlüssel (`bare_conversation_id`), der erst
nach dem ersten Prompt durch die echte Conversation-UUID in
`bound_conversation_id` ersetzt wird. Clients erzeugte IDs werden auf
`[A-Za-z0-9_-]{1,128}` validiert.

Folge-Prompts werden bei laufendem Turn in der Session-Inbox gequeued (`steer`
rückt einen Eintrag nach vorn); `Stop` beendet die gesamte Prozessgruppe des
Turns, auch über mehrere Sub-Turns hinweg. Ist vor dem Prompt ein Revert
gestaggt, committet der Dienst ihn vor der Admission (wie OpenCode
`Session.prompt`) — der neue Turn setzt am Rücksprungpunkt fort statt am alten
Ende anzuhängen.

### Headless: persistenter `stream-json`-Prozess pro Session

Für echte `agy`-/`agy-full`-Executables hält der Dienst pro Session einen
langlebigen `agy`-Prozess mit `--input-format stream-json --output-format
stream-json` (und `--dangerously-skip-permissions`, sofern nicht
`AGY_CONNECTOR_SKIP_PERMISSIONS=0`). Ein Prompt wird als NDJSON-Zeile an stdin
geschickt, danach bleibt der Prozess für weitere Turns, Hintergrund-Tasks und
Timer am Leben — ohne geöffnete TUI und ohne `--server` (das nur für
interaktive lokale Sessions erlaubt ist). Idle-Sessions werden nach
`AGY_CONNECTOR_HEADLESS_IDLE_SECONDS` (Default 900) beendet, maximal
`AGY_CONNECTOR_HEADLESS_MAX_SESSIONS` (Default 4) parallel gehalten. Für
Fake-/ältere CLIs bleibt der One-Shot-Fallback (`--print`); mit
`AGY_CONNECTOR_STREAM_JSON=0`/`1` lässt sich der Modus explizit aus- bzw.
einschalten. Beim Herunterfahren werden offene stdins geschlossen, laufende
Turns noch bis `result` sauber beendet.

Der Erfolg wird **aus der Ausgabe** entschieden, nie aus dem Exit-Code: `agy`
beendet sich bei einer Quota-Wand mal mit 0, mal mit 3, und meldet den Fehler
verschachtelt als

    {"event":"result","result":{"status":"ERROR","error":"…"}}

Ein Blick auf `status` auf der obersten Ebene übersieht damit jeden Fehler. Die
App bekommt in diesem Fall `session.error` plus `session.idle` mit
`outcome: "failed"`, kein erfundenes Erfolgserlebnis.

## Anhänge: Inline-Dateien, Pfad-Referenzen und Raw-Uploads

Alle Anhang-Arten, die die OpenCode-Android-App im `POST /api/session/<id>/prompt`-Body
sendet, laufen über **einen** Ort: `agy_modules/connector/attachments.py`
(`AttachmentStore` / `prepare_prompt`).

| App-Format | Verarbeitung |
| :--- | :--- |
| `files[].uri = "data:<mime>;base64,…"` | Base64/URL-dekodiert, Magic-Bytes-MIME-Erkennung (PNG/JPEG/GIF/WebP/PDF), max. 20 MiB pro Datei, `name` fällt auf `image.png`/`attachment.<ext>` zurück |
| `files[].uri = "media:<sha256>"` | Blob aus dem Store (über frühere Prompts angelegt); unbekannter Hash → 400 |
| `files[].uri = "file:///abs/pfad"` | Datei (max. 20 MiB) oder Verzeichnisliste wird eingelesen; optional `?start=&end=` für Textzeilen |
| `metadata.attachments` | Pfad-Referenzen `{name, mime, path}` (hochgeladene Dateien); werden im effektiven Prompt ergänzt |
| `metadata.displayText/comments/page` | Unverändert gespeichert und im Transkript zurückgegeben (Quote-/Page-/Chip-Rendering) |

Ablauf je Prompt (`msg_id` = Client-ID):

1. Inline-Dateien landen inhaltsadressiert (SHA-256, dedupliziert, 0600) unter
   `<meta_dir>/attachments/blobs/`; der leichte Prompt-Record (`text`,
   `metadata`, Datei-Deskriptoren, `model_text`) liegt in
   `attachments/prompt-records.json` — **nicht** in `connector-meta.json`
   (das wird häufig neu geschrieben). Ein LRU-Cache (96 MiB, 32 Einträge)
   vermeidet wiederholtes Base64-Kodieren beim Transkript-Polling.
2. Inline-Dateien werden einmalig in
   `<workspace>/.agy-connector-attachments/<hash>/` materialisiert (falls der
   Workspace existiert/beschreibbar ist), sonst unter
   `<meta_dir>/attachments/materialized/<hash>/`. `agy --print` bekommt die
   absoluten Pfade über den effektiven `model_text` (`Attached image: \`…\``,
   `Attached text file: …`, `Attached file: …` plus Hinweis für Bilder) und bei
   Materialisierung außerhalb des Workspace `--add-dir <verz.>`; TUI-Bridge und
   Peer-Proxy erhalten denselben `model_text` (Original-`text` nur ohne Anhänge).
3. Die App-sichtbare `text` bleibt exakt der gesendete Text (`""` bei reinem
   Bild), sodass Chips/Quotes unverändert rendern. Transkript-`GET /message`,
   `/message/<id>`, Inbox-Payloads und SSE `session.inbox.enqueued` enthalten
   `files: [{data, mime, name, bytes, (mention)}]` bzw. `metadata`.
4. `reconcile_user_turns` bindet die Client-`msg_id` an den geschriebenen
   `step_type=14`-Step über `text` **oder** `model_text` (normalisiert) und
   persistiert die Bindung sofort (`user_idx_ids`), damit sie einen
   Dienst-Neustart übersteht; `--print` erhält `model_text`. Fallback-Transkripte
   (ohne DB), Export/Import und Forks hydrieren Records über die Message-ID
   (Fork mit DB kopiert die Records auf die neuen User-Message-IDs).
5. `POST /api/experimental/fs/write` nimmt neben dem bisherigen JSON-Modus
   rohe `application/octet-stream`-Uploads (gestreamt in 64-KiB-Chunks, atomar
   per Temp-Datei + `os.replace`) für `<paths.tmp>/uploads/<uuid>/<name>` an
   und antwortet `{"location": {…}, "data": {"path": <absoluter Pfad>}}`.

Limits: 20 MiB pro Anhang, 128 MiB Prompt-Body, 512 MiB Raw-Upload (413 bei
Überschreitung). Blobs und Records sind restartfest; der Transcript-Cache-Key
enthält `attachments.revision`.

## Fehlerpfade müssen den Body lesen

Der Grund für den 404/501-Sturm im Dezember war nicht ein fehlender Endpunkt
allein:

    {"input":{"sessionID":"ses_…"}}GET /api/session/ses_…/inbox HTTP/1.1" 501

Ein `POST` wurde mit 404 beantwortet, **ohne** den Body zu lesen. Die Bytes
blieben im Keep-Alive-Socket und wurden als nächste Request-Zeile geparst —
jede folgende Anfrage auf derselben Verbindung scheiterte. Deshalb ruft jeder
Fehlerpfad `_drain_body()`, `_read_json()` setzt `_body_consumed`, und 204/304
gehen mit `Content-Length: 0` und ohne Body raus. Wer eine Route ergänzt, die
vor dem Parsen ablehnt, muss diesen Pfad einhalten.

## Nachrichten-Reihenfolge und IDs

Die App sortiert den Transkript **nach Message-ID**, nicht nach `time.created` —
so wie OpenCode es mit `ascending()` macht: ein Big-Endian-Zeitwert vorne, damit
ein einfacher String-Vergleich chronologisch ist.

Daraus folgen zwei Regeln, die beide gebrochen waren:

**1. Die ID trägt die Zeit vorne.** Vorher stand der Kind-Buchstabe vorn
(`msg_…a011046`, `msg_…u011015`). Alphabetisch kommt `a` vor `i` vor `u`, also
landeten alle Assistant-Nachrichten vor allen User-Nachrichten und die Idle-Marker
ans Ende. Jetzt:

    msg_<created_ms:013d><step_index:07d><kind><conversation:8>

**2. `time.created` kommt aus der Step-Metadaten, nicht aus der Anfragezeit.**
`turns()` liefert `time_ms` aus dem `Timestamp` in `steps.metadata` (Feld 1).
Vorher fiel jeder Turn auf `now_ms()` zurück — alle Nachrichten hatten denselben
Zeitstempel, und die App hatte gar kein Sortierkriterium.

> [!WARNING]
> `now_ms()` darf hier **nie** als Fallback dienen: die ID wird aus dem Wert
> gebaut, also bekäme derselbe Turn bei jedem Abruf eine andere ID und
> `GET /api/session/<id>/message/<msg>` fände ihn nicht mehr. Der Fallback ist
> der Step-Index — deterministisch und monoton.

## Kurze Antworten und Protobuf-Labels

Der Extraktor nimmt den längsten String-Leaf eines Step-Blobs. Drei Fälle haben
das kaputtgemacht:

| Fall | Symptom | Regel |
| :--- | :--- | :--- |
| Antwort kürzer als 12 Bytes | `BANANE` wurde als Binärdaten verworfen | Längen-Untergrenze ist 2, nicht 12 |
| Feldname länger als die Antwort | App zeigte `agent_misalignment_response` | `_LABEL_RE` erkennt snake_case/camelCase-Labels |
| Base64-Token länger als die Antwort | App zeigte `xKUfa_2wBOmHvdIPgOS0gAw` | `_OPAQUE_TOKEN_RE`: ≥16 Zeichen mit gemischter Groß-/Kleinschreibung |

Ein reines Großbuchstaben-Wort (`BANANE`, `OK`, `APPFENSTER-TEST-99`) ist ein
gültiger Kurztext und wird **nicht** als Label oder Token verworfen.


- **Lesend gelesen, schreibend über `agy`.** Der Connector öffnet
  Antigravity-DBs nur mit `mode=ro`; neue oder fortgesetzte Turns schreibt
  ausschließlich `agy --print` selbst. Zusätzlicher App-Zustand (Queue,
  Rebind, Fallback-Transkript, Titel-/Peer-Metadaten) liegt in
  `connector-meta.json` bzw. `peers.json` (0600).
- **`mode=ro`** auf jeder SQLite-Verbindung, `PRAGMA query_only=ON`, Timeout
  1 s. Eine laufende `agy`-Session wird nicht gestört; eine gesperrte DB
  liefert eben nichts und wird beim nächsten Tick erneut gelesen.
- **Kein Start ohne Passwort auf einer Nicht-Loopback-Adresse.** Der Connector
  gibt sonst deine gesamte Konversationshistorie im Netz frei.
- **Kein mDNS.** Ein Broadcast würde die Existenz der Historie im Netz
  verbreiten, ohne dass du es je entschieden hast. Peers sind explizit.

## Das Fenster, das die App anfordert

`GET /api/session/<id>/message` kennt `order` (`asc` | `desc`, Default `desc`),
`limit` (1–200, Default 50) und `cursor`. Die App öffnet eine Unterhaltung mit
`order=desc&limit=30` und rendert, was sie bekommt.

`desc` heißt **neueste zuerst**: die neuesten `limit` Nachrichten, absteigend.
Vorher wurde immer von vorne geschnitten — bei einer 4100-Step-Konversation
antwortete der Connector mit dem ersten Prompt vom Vortag, und die Nachricht,
die der Nutzer gerade geschrieben hatte, war nicht im Fenster. Genau das sieht
wie „die letzte Nachricht fehlt" aus.

Der Default ist `desc`, nicht `asc`: die Referenz
(`packages/server/src/handlers/message.ts`) macht es genauso, und die App
verlässt sich darauf, wenn sie ohne `order` neu lädt.

## Blättern: der Cursor

Eine Seite allein genügt nicht. Die App fragt **einmal** mit `limit=30` und
blättert dann über `cursor.next`. Fehlte der Cursor, blieb es bei den neuesten
30 einer Unterhaltung mit 1338 Nachrichten — der Rest war unerreichbar, was
sich wie „nur die letzte Nachricht kommt an" liest.

Die Antwort trägt zwei opake Cursor:

```json
{"data": [...], "cursor": {"previous": "eyJpZCI6...", "next": "eyJpZCI6..."}}
```

Sie sind base64url-kodiertes JSON mit `id` (Anker-Nachricht), `order` und
`direction` (`next` | `previous`) — dieselbe Form wie im Referenzserver. Der
Client reicht sie nur zurück, er interpretiert sie nicht.

Regeln, die der Handler einhält:

- `cursor` **und** `order` zusammen → `400 InvalidCursorError` (die Referenz
  lehnt das Paar ab, weil der Cursor die Order schon trägt).
- Unbekannter Anker → leere Seite, kein Fehler. Nach einem Rücksprung kann ein
  Cursor genau darauf zeigen.
- Unlesbarer Cursor → `400`, nicht `500`.
- `direction=previous` läuft gegen die angefragte Order und wird vor der
  Antwort zurückgedreht, damit die Seite immer in der angefragten Richtung
  liest.
- Die Cursor werden immer gesetzt, solange die Seite Nachrichten enthält; das
  Ende der Unterhaltung erkennt der Client an einer leeren Folgeseite.

> [!IMPORTANT]
> Der Idle-Marker ist Teil des Transkripts, nicht eine Verzierung der ersten
> Seite. Läge er nur dort, verschwände er, sobald der Nutzer zurückblättert.

## Suche: progressiv von neu nach alt

`GET /api/session?search=…` sucht zuerst in Antigravitys eigener
`conversations_fts`-Tabelle (schneller Pfad ohne Parsen von
Konversations-DBs) und fragt nur die letzten **7 Tage** ab, sortiert neueste
zuerst. Body-Treffer erscheinen mit einem Snippet im Titel (`Titel · …`), damit
die App-Inhaltssuche sie anzeigen kann. Pollt die App dieselbe Suche weiter
(ohne Cursor), weitet der Connector das Fenster auf **90 Tage**, **1 Jahr** und
schließlich die gesamte Historie aus — frühere Treffer bleiben erhalten, ältere
kommen hinzu. Der App-Suchbildschirm pollt dafür automatisch in Runden
(`sessionSearchPollInterval`/`sessionSearchPollRounds`) und bricht beim
Query-Wechsel oder Leeren sofort ab. Live noch nicht in `history.db` oder der
FTS indexierte Konversationen (inkl. Brain-Dokumente und aktueller Turns)
werden als Fallback mitgeprüft. Voraussetzung ist eine stichwortartige Query;
leere Queries liefern die normale Session-Liste.

Beim Blättern über `cursor` trägt der Cursor `search`, Filter und
`search_stage`, sodass eine Folgeseite exakt dieselbe Treffermenge liest
(`advance_stage=False`) und die App nur `cursor` + `limit` senden muss.
FTS-Treffer, die bereits im Index liegen, werden nicht zusätzlich durch
vollständiges Parsen jeder Konversations-DB geprüft.

## Leere Antigravity-Konversationen

Fehlgeschlagene oder abgebrochene `agy`-Läufe können Einträge mit
`step_count=0`, leerem Titel/Preview und einer Konversations-DB ohne
`steps`-Zeilen hinterlassen. Antigravitys eigene TUI blendet sie über
`step_count>0` aus; der Connector tut dasselbe:

- `_summaries()`/`list_conversations()`, Suche, Stats, Projekte und
  MCP-Listen überspringen solche Konversationen; `GET /api/session/<id>`
  liefert für sie `404`.
- Bleibt die Summary-Zählung hinter der DB zurück (`step_count=0`, aber
  `steps` hat Zeilen), bleibt die Konversation sichtbar (`is_empty_conversation`
  prüft die DB, gecacht per Datei-Stat).
- Lokal in der App angelegte Sessions (`POST /api/session`), Session-Overrides,
  Pending-Inbox-Prompts, Fallback-Transkripte und Forks bleiben unabhängig
  davon sichtbar, auch vor dem ersten `agy`-Turn.
- Der Titel-Fallback `proj · Session <8hex>` wird für wirklich leere
  Konversationen (keine Turns) nicht mehr erfunden; sie bekommen `Konversation <id>`.
- Nicht-destruktiv: die vorhandenen leeren Konversations-DBs/Summary-Zeilen
  werden nur ausgeblendet, nicht gelöscht.

## Projekte, Titel und Watcher-Stabilität

- **Titel:** Bevorzugt `history.db` (`h_last`), sonst `conversation_summaries`
  (`title`/`preview`), zuletzt ein lesbarer Fallback — Platzhalter wie
  „Neue Antigravity-Session“ werden beim Rebind ersetzt.
- **Projekte:** Jede Konversation hängt über `_canonical_project_id` am echten
  Workspace-Ordner. Antigravitys Platzhalter (`default-cli-project`,
  `antigravity`, `global`, …) wird nie geteilt; der Untertitel zeigt den
  Ordner, nicht `agy`.
- **Watcher/Cursor:** `_watch_loop` verwechselt benigne Meta-Anreicherungen
  (Titel-/Projekt-Backfill, Rebind) nicht mehr mit einem `revert`; Cursor
  tragen neben der ID auch semantische Anker (Art/Zeit/Ordinal), sodass
  hochscrollendes Nachladen nach Message-ID-Rebinding nicht abbricht.

## Fork, Umbenennen und Revert schreiben in Antigravitys Index

Antigravitys TUI liest Titel und Sichtbarkeit nicht aus
`connector-meta.json`, sondern aus `conversation_summaries.db`:

- **Fork (`POST /api/session/<id>/fork`)** legt die geklonte
  Konversations-DB an **und** schreibt eine Zeile in
  `conversation_summaries` sowie Header-/Chunk-Zeilen in `conversations_fts`
  (Header `chunk_index=-1` trägt Titel, Workspace, Projekt, Step-Count und
  frischen Zeitstempel). Ein Fork wird **nie** in `conversation_parents`
  eingetragen — diese Tabelle blendet die TUI-Liste aus. Bei einem partiellen
  Fork (`{"before": <messageID>}`) werden Schritte, FTS-Chunks jenseits der
  Grenze und `raw_summary`-Metadaten beschnitten, sodass entfernter Text nicht
  über die Suche wieder auftaucht; die Parent-Konversation bleibt unberührt.
- **Umbenennen (`PATCH /api/session/<id>`)** spiegelt den Titel in
  `conversation_summaries.title`, in die FTS-Headerzeile und in das
  verschachtelte Titel-Submessage (`raw_summary` Feld 15) — Feld 1 bleibt der
  Preview-/Quelltext und wird nicht überschrieben.
- **Revert (`/revert/stage` → `/revert/commit`)** folgt OpenCodes Semantik:
  `stage` validiert die Message-Grenze (`404 MessageNotFoundError` mit
  `sessionID`/`messageID`, `409 SessionBusyError` bei laufender Session) und
  persistiert die Grenze; `commit` löscht alle SQLite-Schritte ab der Grenze
  inklusive (`idx >= cutoff`) samt `gen_metadata`, `executor_metadata`,
  `parent_references`, `battle_mode_infos`, schreibt Step-Count/Last-User-Index
  in `raw_summary`/`trajectory_metadata_blob`, entfernt überlappende
  FTS-Chunks und sendet `session.revert.committed` mit `data.to=messageID`.
  Die App schneidet das Transkript an dieser ID. `DELETE /revert` ist Redo:
  es verwirft nur den gestagten Zustand, ohne Schritte zu löschen. Ohne
  SQLite-DB (Fallback-Transkript) wird die Nachrichtenliste entsprechend
  gekürzt.
- **Persistente Client-IDs:** App-Prompts tragen client-generierte IDs. Der
  Connector persistiert die Zuordnung `Message-ID → Step-Index` in
  `connector-meta.json`, damit ein Revert-Boundary auch nach einem
  Dienst-Neustart auflöst. Beim Rebind einer neuen App-Session auf die echte
  Conversation-UUID wandern die Bindungen mit.
- **Startup-Reconciliation:** Ältere Connector-Versionen aktualisierten nur
  `connector-meta.json`. Beim Dienststart werden Legacy-Forks ohne Indexzeilen
  nachgetragen, abweichende Titel synchronisiert und alte gestagte Reverts ohne
  validierte Grenze über `resolve_revert_boundary()` aufgelöst (gültige
  Rücksprünge bleiben erhalten, ungültige werden verworfen), damit ein Prompt
  nie auf einem veralteten Prä-Fix-Revert arbeitet. Ein neuer Prompt auf einer
  bestehenden oder geforkten Session wird niemals auf eine von der CLI
  gemeldete Parent-Conversation zurückgebunden; nur eine brandneue
  App-Session bindet ihre frisch erzeugte Conversation-UUID.

Die Regressionstests in `tests/test_connector.py`
(`TestServiceOnlyForkRenameRevert`) fahren diese Pfade ausschließlich über die
Service-HTTP-API mit realistischen Summary-/FTS-Schemata.

## Ein Rücksprung in agy-full erreicht die App

Ein Rücksprung passiert in `agy-full`, also in einem **anderen Prozess**. Der
Connector schreibt nie in eine Konversations-DB; er kann die Änderung deshalb
nicht beim Schreiben bemerken.

`ConnectorState` beobachtet daher jede Konversation, die die App gerade liest
(`watch`), und vergleicht alle zwei Sekunden eine Signatur aus
`COUNT(*)`, `MAX(idx)` und einem Digest der letzten acht Payloads. Ändert sie
sich, geht ein `session.updated` über `/api/event` an die App, die daraufhin
Sessions und Nachrichten neu lädt.

Warum nicht inotify: `agy` schreibt im WAL-Modus, ein Dateisystem-Event feuert
also auf das Journal und sagt nichts darüber, ob sich das *Transkript* geändert
hat. Warum nicht nur `MAX(idx)`: ein Rücksprung, der einen Step durch einen
anderen ersetzt, lässt Anzahl und Maximum gleich — die Signatur muss den Inhalt
mitnehmen.

Belegt an `d9836842-…`: sieben Seiten à 200, **1339 Nachrichten, 0 Duplikate**,
bis zur ersten Nachricht der Unterhaltung.

## Eine App-Nachricht ist ein echter User-Turn

`POST /api/session/<id>/prompt` läuft als

    agy --conversation <id> --print <text> --output-format stream-json

und `agy` schreibt den Text als `user_input`-Step in dieselbe Konversations-DB,
die `agy-full` liest. Belegt an der openchrome-Konversation:

```
idx=4179 type=14  'APP-NACHRICHT-TEST-4242'
```

Was in der App getippt wird, steht anschließend in `agy-full` an der Stelle, an
der man es selbst getippt hätte — und die App liest jeden Turn, den `agy-full`
schreibt. Beide Richtungen teilen eine Quelle, es gibt keine zweite Wahrheit.

## Der System-Prompt verdeckt die Nachricht nicht

Ein User-Turn trägt neben dem Text den ganzen System-Prompt: Skill-Namen,
Tool-Namen, Pfade — als tief verschachtelte Leaves. Die Auswahl „längster
String-Leaf" lieferte deshalb `skills` statt `nächste Runde`.

Die Regel ist jetzt die **Tiefe**: der echte Text liegt auf der minimalen
Verschachtelungstiefe, direkt neben den Framing-IDs. Erst innerhalb dieser
Ebene entscheidet die Länge.

## Sessions zwischen Rechnern

Jede Maschine läuft ihren eigenen Connector. Peers werden über Einmal-Codes
gekoppelt (`POST /api/connector/peer/invite` → `/claim`) und in
`~/.gemini/antigravity-cli/connector/peers.json` (0600, nie über die API
ausgegeben) gespeichert; alternativ `--peer http://host#name` oder
`AGY_CONNECTOR_PEERS`. Session-IDs werden namensraum-qualifiziert:
`ses_<peer>~<uuid>`. Listen und Lesen werden an den Besitzer-Peer geroutet;
auch schreibende App-Aufrufe (Prompt, Interrupt, Fork usw.) werden über den
Peer weitergeleitet, sodass eine auf dem PC laufende Konversation auf dem
Tablet fortgesetzt werden kann. `X-Agy-Peer-Hop` stoppt Weiterleitungsschleifen;
Tokens/URLs bleiben in `PeerStore.list()` redigiert.

### MCP-Tools: eine Session fragt die andere

```bash
agy-connector --mcp        # stdio, für MCP-Clients
```

| Tool | Zweck |
| :--- | :--- |
| `peer_list` | Erreichbare Maschinen, Version, Hostname |
| `peer_sessions` | Sessions eines Peers, neueste zuerst |
| `peer_ask` | **Die Frage:** Stichwortsuche über die Transkripte eines Peers, Treffer mit Maschine + Session als Quelle |
| `peer_digest` | Erste Anfrage, letzte Antwort, Turn-Zahl einer Peer-Session |
| `peer_messages` | Turns einer Peer-Session, in Reihenfolge |
| `local_sessions` | Eigene Konversationen, neueste zuerst |

`peer_ask` liefert **echte Transkript-Turns**, keine Zusammenfassung. Ein
Agent auf Maschine A kann damit fragen: „was habt ihr zu 3D auf e5010
herausgefunden?" und bekommt die belegte Antwort samt Session-ID.

Beispiel-Antwort:

```json
{
  "question": "WhatsApp APK reverse engineering",
  "hits": [{
    "peer": "box2",
    "session_id": "ses_box2~43f98645-bac1-46fb-8899-6f1d9de9829c",
    "session_title": "Reverse Engineer WhatsApp Echo Suppression",
    "role": "user",
    "score": 0.87,
    "text": "nehme dir neuste WhatsApp apk und reverse engineere die mit ..."
  }]
}
```

## Wie die Daten gelesen werden

Ein `step_payload` ist ein Protobuf-Blob. Statt das interne Schema zu
verdrahten (das wäre an eine instabile Version gebunden), läuft der Connector
die Felder strukturell ab: ein Feld ist `<varint tag><payload>`, Wire-Type 2 ist
längenpräfigiert und damit entweder String oder verschachtelte Nachricht —
entschieden daran, ob die Bytes als UTF-8 mit ≥ 95 % druckbaren Zeichen
dekodieren.

Die Nachricht ist der **längste Prosa-Leaf**. IDs (UUID, Hex, `bot-…`) werden
verworfen, und wenn derselbe Text zweimal vorkommt (außen mit angeklebtem
Längenpräfix, innen exakt), gewinnt die exakte Kopie — erkannt daran, dass sie
ein echter Teilstring der anderen ist. Kein Zeichen-Raten.

Tool-Aufrufe (`update_steps {…}`, `{"CommandLine": …}`) sind Rahmung, kein
Dialog, und werden verworfen. Ein Transkript aus Kommandozeilen wäre unlesbar.

## Grenzen — was der Connector *nicht* kann

- **Nicht die ganze App.** Der Vertrag hat 171 Pfade. Bedient sind die Pfade
  für Sessions, Transkript, Live-Events, Datei-/VCS-Browser, Suche, Queue,
  Accounts/Modelle und Peer-Kollaboration. Terminal-PTY, Plugin-Marketplace,
  Voice und Permission-Rückfragen fehlen weiterhin; die App zeigt diese Flächen
  leer oder gar nicht an.
- **TUI-Bridge ist optional.** Ohne offene `agy-full` arbeitet der Dienst
  eigenständig. Ist eine TUI am selben Socket verbunden, nimmt der Dienst sie
  für Prompts mit; die Autorität über Session-/Queue-Zustand bleibt beim
  Dienst. SSE-Frames folgen dem OpenCode-Envelope
  `{"id","created","type","data"}` mit `session.inbox.*`,
  `session.execution.*`, `session.step.*`, `session.text.*`, `session.status`
  und `session.revert.committed`.
- **Speicher-/Kostenbegrenzung:** Geparste Step-Snapshots sind als
  unveränderliche Tupel gecacht und auf 8 Einträge bzw. 64 MiB begrenzt
  (LRU-Eviction), damit lange Konversationen mit Tool-Ausgaben nicht hunderte
  MB im Dienst halten. Innerhalb der letzten 8 Snapshots werden unveränderte
  Step-Zeilen inkrementell wiederverwendet (nur neue/geänderte Zeilen werden
  geparst). Fertig gebaute OpenCode-Transkripte liegen signatur- und
  bindungsgebunden in einem 4-Session-Cache (`ConnectorState`), sodass
  Watchdog-/App-Polls bei unveränderter Session nicht tausende SQLite-Zeilen
  neu aufbauen. Die progressive Such-Stage-Map ist auf 512 Queries
  begrenzt. Es gibt genau einen Zustandsbesitzer (`ConnectorState`); Lookups
  leiten Overrides frisch aus `connector-meta.json` ab statt Kopien doppelt zu
  halten.
- **Peer-Zugriff nur mit Kopplung.** Ohne Peer-Eintrag/Token bleibt eine fremde
  Session unerreichbar; die API gibt keine Secrets aus.
- **Titel-Fallback.** Fehlen `history.db` und Summary-Titel, greift `preview`,
  sonst `Konversation <id-prefix>`.

## Tests

```bash
PYTHONPATH=. python3 -m unittest tests.test_connector -v
```

Deckt Schema-Formen, OpenCode-SSE-Envelope, `/wait`/`/active`/`/interrupt`,
`stream-json`-Antworten (`agent_response`), Protobuf-Extraktion, DB-Watcher
(`session.revert.committed` und externe TUI-Turns), Service-only-Fork-Sichtbarkeit
(Summary + FTS, kein `conversation_parents`), Titel-Sync, echten physischen
Revert inklusive Busy-409/MessageNotFound-404/Auto-Commit/Persistenz über
Neustart und Fallback-Transkript, progressive Suche, kanonische Projekt-IDs,
Cursor-Stabilität, eigenständige neue App-Sessions mit Konversations-Bindung
und Fallback-Transkript, TUI-PTY-Bridge sowie HTTP- und LAN-Peer-Verträge
inklusive Pairing und Fernfortsetzung ab.
