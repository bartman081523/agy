# Antigravity Connector — die OpenCode-App als Frontend für Antigravity

Der Connector lässt die **OpenCode App** (Handy/Desktop) Antigravity-Sessions
anzeigen und steuern — **ohne OpenCode installiert zu haben**, ohne Node, ohne
Bun. Er bedient den Wire-Contract der App direkt aus den Antigravity-Datenbanken,
mit Python-Standardbibliothek.

```
OpenCode App  ──HTTP/SSE──►  agy-connector  ──read-only──►  conversation_summaries.db
   (Handy)                    (Python)                       conversations/<id>.db
                                   │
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
agy-connector --peer http://192.0.2.x:47800#tablet --token http://192.0.2.x:47800=passwort
```

## Als Dienst betreiben (empfohlen)

Ein Connector, der nur so lange lebt wie ein Terminalfenster, ist für ein Handy
nutzlos: die App verbindet bei jedem Aufwachen neu, und jeder Versuch gegen
einen toten Port heißt „Server nicht erreichbar". Der Dienst hält einen Prozess
am Laufen, startet ihn nach einem Absturz neu und beim Login wieder.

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
```

Ohne die Option wird nichts am Dienst geändert; `--dry-run` zeigt nur, was
passieren würde.

## Koppeln (Pairing)

Der Weg, ein Gerät zu verbinden, ohne ein Passwort auf dem Handy zu tippen:

```bash
agy-connector pair
```

Das gibt einen Einmal-Link aus, 5 Minuten gültig:

```
  Open a link to connect. Links work once and expire in 5 minutes.

  http://192.0.2.x:47800/auth/connect/8Kj2-xQ...
```

Link auf dem Handy öffnen oder in der App einfügen — der Connector tauscht den
Code gegen ein **Session-Token**. Das Token ersetzt danach das Passwort überall:
Basic, Bearer, Cookie. Der Code wird beim Einlösen gelöscht, ein weitergegebener
Link ist also nicht wiederverwendbar.

Das Token ist `<Ablauf>.<HMAC>`, signiert mit einem Schlüssel aus dem Passwort.
Ein Passwortwechsel entwertet damit **alle** Tokens auf einmal.

In der App als Server `http://<host>:47800` eintragen, Benutzername beliebig,
Passwort wie gesetzt — oder den Pairing-Link nutzen.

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
| GET | `/api/session` | Sessions, neueste zuerst (`limit`, `search`, `parentID=null`, `archived`) |
| POST | `/api/session` | Leere Session anlegen |
| GET | `/api/session/<id>` | Eine Session |
| PATCH | `/api/session/<id>` | Titel/Archiv (204; Antigravity bleibt append-only) |
| DELETE | `/api/session/<id>` | Nur lokal erzeugte Sessions |
| GET | `/api/session/<id>/message` | Turns einer Session |
| GET | `/api/session/<id>/message/<msg>` | Eine Nachricht |
| POST | `/api/session/<id>/prompt` | Prompt **an die bestehende** Konversation anhängen (`agy --conversation`) |
| GET | `/api/session/<id>/inbox` | `{data:[]}` — nichts wartet auf Zustellung |
| POST | `/api/session/<id>/interrupt` | `{interrupted:false}` — kein Agent im Prozess |
| GET | `/api/session/<id>/diff` | `{data:[]}` — keine Snapshots pro Turn |
| GET | `/api/session/<id>/permission` | `{data:[]}` |
| POST | `/api/session/<id>/revert/stage` | Echo der `messageID`, keine Dateien |
| POST | `/api/session/<id>/revert/commit` | 204 |
| DELETE | `/api/session/<id>/revert` | 204 |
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
| GET | `/api/fs/read/<pfad>` | Bytes einer Datei (`application/octet-stream`) |
| GET | `/api/fs/find` | Dateisuche per Name, bounded |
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
| GET | `/api/event` | SSE-Stream, beginnt mit `server.connected` |

Leere Antworten sind hier **keine Platzhalter**, sondern die Wahrheit: der
Connector hostet keinen Agent-Loop, also gibt es nichts zu unterbrechen, keine
Inbox und keine Revert-Snapshots. Eine falsche Form wäre schlimmer als eine
leere, weil die App jede Antwort gegen ihr Schema prüft.

Auth: HTTP Basic (beliebiger Benutzername + Passwort), Bearer-Token oder
Session-Cookie — dieselben drei, die die App ohnehin sendet.

## Prompts laufen in der bestehenden Konversation

`POST /api/session/<id>/prompt` startet **keine** neue Konversation. Der Worker
ruft

    agy --conversation <conversation-id> --print <text> --output-format stream-json

damit der Turn dort landet, wo der Nutzer ihn erwartet: in Antigravitys eigener
History. Der alte Handler benutzte `--print=<text>` ohne `--conversation`; die
App zeigte die Antwort, die Konversation wuchs aber nie — genau der Fehler, den
man als „die Nachricht kommt nicht an" wahrnimmt.

Der Erfolg wird **aus der Ausgabe** entschieden, nie aus dem Exit-Code: `agy`
beendet sich bei einer Quota-Wand mal mit 0, mal mit 3, und meldet den Fehler
verschachtelt als

    {"event":"result","result":{"status":"ERROR","error":"…"}}

Ein Blick auf `status` auf der obersten Ebene übersieht damit jeden Fehler. Die
App bekommt in diesem Fall `session.error` plus `session.idle` mit
`outcome: "failed"`, kein erfundenes Erfolgserlebnis.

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


- **Lesend.** Die einzige schreibende Aktion ist `POST .../prompt`, und die
  startet `agy --print` als **neue** Konversation. Eine bestehende
  Konversations-DB wird nie beschrieben.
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

Jede Maschine läuft ihren eigenen Connector. Ein Peer ist nur URL + Passwort.
Session-IDs werden namensraum-qualifiziert: `ses_<peer>~<uuid>`. Das macht eine
Session von einem anderen Rechner in der App adressierbar — das Öffnen routet
zurück zum Peer, der sie besitzt, und schreibt dort nichts.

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

- **Nicht die ganze App.** Der Vertrag hat 171 Pfade. Bedient sind die, die
  Liste, Transkript und Live-Events tragen. Datei-Browser, Terminal, Diffs,
  Formulare, Plugin-Marketplace und Voice fehlen. Die App zeigt diese Flächen
  leer oder gar nicht an.
- **Prompt-Ausführung & TUI-Bridge.** `POST .../prompt` leitet Nachrichten an eine bereits offene `agy-full`-TUI (per lokalem UNIX-Socket `tui_bridge`) weiter, falls die Konversation gerade im Terminal geöffnet ist, oder startet andernfalls headless `agy --conversation <id> --print --output-format stream-json`. SSE-Frames folgen dem OpenCode-Envelope `{"id","created","type","data"}` mit `session.inbox.*`, `session.execution.*`, `session.step.*`, `session.text.*`, `session.status` und `session.revert.committed`.
- **Kein Schreiben in Peer-Sessions.** Über das Netz wird nur gelesen.
- **Titel.** `conversation_summaries.title` ist oft leer; dann greift
  `preview`, sonst `Konversation <id-prefix>`. Die App zeigt das so an.

## Tests

```bash
PYTHONPATH=. python3 -m unittest tests.test_connector -v
```

Deckt Schema-Formen, OpenCode-SSE-Envelope, `/wait`/`/active`/`/interrupt`,
`stream-json`-Antworten (`agent_response`), Protobuf-Extraktion, DB-Watcher
(`session.revert.committed` und externe TUI-Turns), TUI-PTY-Bridge sowie
HTTP- und LAN-Peer-Verträge ab.
