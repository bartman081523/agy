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
agy-connector --peer http://192.168.178.96:47800#tablet --token http://192.168.178.96:47800=passwort
```

In der App als Server `http://<host>:47800` eintragen, Benutzername beliebig,
Passwort wie gesetzt.

## Endpunkte

| Methode | Pfad | Zweck |
| :--- | :--- | :--- |
| GET | `/api/info` | Version, Hostname, URLs, `paths.tmp` |
| GET | `/api/project` | Projekte (ein Projekt pro Workspace) — **die App ruft das bei jedem Verbinden** |
| GET | `/api/location` | Verzeichnis + Projekt, in dem die App arbeitet |
| GET | `/api/agent` | Agenten, verpackt als `{location, data}` |
| GET | `/api/config` | Leere Dokumentliste (die App nutzt dann ihre Defaults) |
| GET | `/api/session/active` | `{data:{}}` — kein Agent läuft; **400 ließ die App den Server für kaputt halten** |
| GET | `/api/session` | Sessions, neueste zuerst (`limit`, `search`, `parentID=null`, `archived`) |
| POST | `/api/session` | Leere Session anlegen |
| GET | `/api/session/<id>` | Eine Session |
| GET | `/api/session/<id>/message` | Turns einer Session |
| POST | `/api/session/<id>/prompt` | Prompt starten (neue agy-Konversation) |
| GET | `/api/event` | SSE-Stream, beginnt mit `server.connected` |

Auth: HTTP Basic (beliebiger Benutzername + Passwort), Bearer-Token oder
Session-Cookie — dieselben drei, die die App ohnehin sendet.

## Sicherheit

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
- **Prompt-Antworten sind asynchron und grob.** `POST .../prompt` startet `agy`
  und publiziert `session.message` / `session.idle`. Die Token-für-Token-
  Wiedergabe hängt am `stream-json`-Format von `agy`; aktuell werden
  `agent_text`-Schritte durchgereicht, soweit sie im Stream auftauchen.
- **Kein Schreiben in Peer-Sessions.** Über das Netz wird nur gelesen.
- **Titel.** `conversation_summaries.title` ist oft leer; dann greift
  `preview`, sonst `Konversation <id-prefix>`. Die App zeigt das so an.

## Tests

```bash
PYTHONPATH=. python3 -m unittest tests.test_connector -v
```

37 Tests: Schema-Formen (jedes Pflichtfeld), Protobuf-Extraktion (inkl.
verschachtelter Doppelung und Müll), Dialog-Filter, Zeitstempel mit Nanosekunden,
Quell-Lesen, HTTP-Vertrag gegen einen echten Server (Auth, 404, Formen),
Loopback-Schutz, Peer-Namensraum, Scoring, `query_peer`.
