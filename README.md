# LoxBerry-Plugin: VdS 2465 Server (MQTT)

Dieses Plugin macht den LoxBerry zur **VdS-2465-Empfangszentrale** (NSL) für IP-Übertragungsgeräte von
Alarmanlagen (VdS 2465-S2, TCP, optional AES) und veröffentlicht alle Meldungen per MQTT. Das
**LoxBerry MQTT Gateway** reicht sie an den Miniserver weiter.

Das Protokoll (`bin/vds_lib.py`) stammt aus
[cruunnerr/ha-vds2465-server](https://github.com/cruunnerr/ha-vds2465-server) (MIT).

## Installation
1. ZIP in LoxBerry unter *System → Plugin-Verwaltung* installieren (benötigt `python3-cryptography`,
   `python3-paho-mqtt`, werden per apt automatisch installiert). Voraussetzung: **MQTT Gateway** ist installiert.
2. Plugin öffnen → Gerät anlegen (Identnummer, Schlüsselnummer, AES-Key) → Speichern.
3. Übertragungsgerät der Anlage: Protokoll VdS 2465-S2, Ziel-IP = LoxBerry, Port 4100 (Standard).
4. Im MQTT Gateway die Subscription `home/vds2465/#` anlegen. **LoxBerry 4 / Gateway V2:** Subscriptions sind
   Opt-in – ohne diese Subscription kommt nichts am Miniserver an. (Gateway V1: `home/#` ist meist schon abonniert.)
   Danach Gateway neu starten und im MQTT-Finder prüfen, ob `home/vds2465/...` auftaucht.

## Topics (Basis `home/vds2465`)
| Topic | Wert |
|---|---|
| `<base>/daemon/online` | 1/0 (Last Will) |
| `<base>/<ident>/connected` | 1/0 Übertragungsgerät verbunden |
| `<base>/<ident>/input/<adr>/state` | 1 = ausgelöst/ein, 0 = zurückgesetzt/aus |
| `<base>/<ident>/output/<adr>/state` | Rückmeldung Ausgang |
| `<base>/<ident>/output/<n>/set` | **Eingang**: `1`/`0` schaltet Ausgang n (nur wenn Anzahl Ausgänge ≥ n) |
| `<base>/<ident>/code/<n>` | Ereignis ohne Wert (nicht retained); Option `code_payload` in der Konfiguration, `"1"` sendet eine 1. `n` = Code der VdS-Tabelle, z. B. 34 Einbruch ausgelöst, 162 Einbruch zurückgesetzt, 97 scharf, 225 unscharf |
| `<base>/<ident>/last_message/{text,code,adresse,bereich,geraet,zustand,quelle,priority,…}` | Details der letzten Meldung |
| `<base>/<ident>/last_message/json` | komplette Meldung als JSON |
| `<base>/<ident>/last_message/timestamp` | Unix-Zeit, wird **zuletzt** gesendet (als Trigger nutzbar) |
| `<base>/<ident>/monitoring/overdue` | 1 = Testmeldung überfällig |
| `<base>/<ident>/monitoring/last_test` | Unix-Zeit der letzten Testmeldung |

Im Miniserver heißen die virtuellen Eingänge wie das Topic mit `_` statt `/`
(z. B. `home_vds2465_123456_code_34`). Alle Codes: siehe README des Original-Projekts.

## Direkt zu Loxone per UDP (ohne MQTT)
Optional (parallel zu MQTT): Der Daemon sendet jede Änderung als UDP-Paket `VDS <ident> <name>=<wert>` an den
Miniserver. Die Miniserver-IP wird aus der LoxBerry-Konfiguration übernommen (oder manuell eingetragen).

- Loxone Config: virtueller UDP-Eingang auf dem gewählten Port, je Wert eine Befehlserkennung, z. B.
  `VDS 123456 code_34=\v` (Einbruch ausgelöst, Wert immer 1; zurückgesetzt kommt als `code_162`), `VDS 123456 input_5=\v`, `VDS 123456 connected=\v`.
  Namen = MQTT-Topic mit `_` statt `/` (ohne `state`), Details der letzten Meldung als `last_code`, `last_state`
  (1/0), `last_adresse`, `last_timestamp`, `last_text` …
- Ausgänge: virtueller UDP-Ausgang an `<LoxBerry-IP>:<Empfangsport>`, Befehl bei EIN `VDS set 123456 output_1=1`,
  bei AUS `VDS set 123456 output_1=0`. Angenommen werden nur Pakete von der Miniserver-IP.
- UDP hat keine Empfangsbestätigung; Zustände werden daher zyklisch wiederholt (Standard 300 s).

## Hinweise
- Konfiguration: `config/plugins/vds2465/vds2465.json`; Änderungen übernimmt der Daemon ohne Neustart.
- Log: `log/plugins/vds2465/vds2465d.log` (auch in der Plugin-Oberfläche).
- Der AES-Key liegt im Klartext in der Konfigurationsdatei (wie im HA-Original).
