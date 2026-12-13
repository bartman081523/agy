"""SymComp Connector — the OpenCode App wire contract, served from Antigravity.

Why
---
The OpenCode App talks to a server over a small, fixed HTTP contract. That
contract is not OpenCode-specific: it is "list sessions, read a session's
messages, subscribe to events". Antigravity keeps exactly that data in its
conversation SQLite databases.

This package serves that contract from Antigravity, so the OpenCode App can be
used as a front end for Antigravity sessions — without OpenCode installed and
without a Node/Bun runtime. Everything here is Python standard library only.

Wire contract (verified against a live server, OpenAPI 171 paths, 2026-12-13):

    GET  /api/info                        -> ServerInfo
    GET  /api/session                     -> {data: [Session.Info], cursor}
    POST /api/session                     -> {data: Session.Info}
    GET  /api/session/:id                 -> {data: Session.Info}
    GET  /api/session/:id/message         -> {data: [Session.Message], cursor}
    POST /api/session/:id/prompt          -> {data: SessionInbox.User}
    GET  /api/event                       -> text/event-stream

Auth is HTTP Basic with any username and the server password, or a session
token from pairing. Both are accepted here.

Modules
-------
schema    the exact JSON shapes the App validates client-side
sources   read-only access to Antigravity conversations (steps, summaries)
server    the HTTP/SSE server implementing the contract
lan       peer registry: sessions on other machines over the LAN
"""
