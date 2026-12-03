# pg-mongo-source-connector

PostgreSQL / EDB EPAS na tables ne **ek j Kafka topic** (`sourceMongo_db`) ma mukto Kafka Connect **source plugin**.
Message nu format **MongoDB source connector jevu j** chhe. Fakt be farak chhe:

- `ns.coll` = source **table** nu naam
- vadhara nu top-level field `"dbType": "RDBMS"`

```
EPAS/PostgreSQL ──(logical replication, pgoutput)──► pg-mongo-source (Kafka Connect)
                                                         │  Mongo change-event JSON
                                                         ▼
                                         topic sourceMongo_db  ◄── MongoDB source connector (same topic)
                                                         ▼
                                         mongo-cdc-subscriber ──► MongoDB bronze_db
```

## Message no namuno

```json
{"_id": {"_data": "00000000026A16600000035600000002"},
 "operationType": "update",
 "clusterTime": {"$timestamp": {"t": 1795629509, "i": 2}},
 "wallTime": {"$date": {"$numberLong": "1795629509813"}},
 "fullDocument": {"_id": {"$numberInt": "1"}, "stationId": {"$numberInt": "1"}, "name": "Ahmedabad Main",
                  "address": {"city": "Ahmedabad", "pincode": "380001"}, "capacityKw": {"$numberDouble": "150.5"}},
 "ns": {"db": "proddb", "coll": "station"},
 "documentKey": {"_id": {"$numberInt": "1"}},
 "updateDescription": {"updatedFields": {...}, "removedFields": [], "truncatedArrays": []},
 "dbType": "RDBMS"}
```

| Source ma shu thayu | Event |
|---|---|
| Juno data (table pehli vaar add karo) | `insert`, `_id: {"_id": pk, "copyingData": true}` (copy_existing jevu) |
| INSERT | `insert` + `fullDocument` |
| UPDATE | `update` + `fullDocument` (updateLookup jevu) + `updateDescription` |
| UPDATE (motu TOAST column send na thayu, REPLICA IDENTITY FULL nathi) | `update` fakt `updateDescription.updatedFields` sathe (subscriber `$set` kare chhe) |
| PK badlayo | juna PK nu `delete` + nava PK nu `insert` |
| DELETE | `delete` (subscriber soft delete kare chhe) |
| TRUNCATE | `drop` (subscriber collection drop kare fakt `apply.drop=true` hoy tyare) |

Kafka key = `{"_id": <pk>}` chhe, etle ek row na badha events ek j partition ma jay chhe ane order sachvay chhe
(`key.format=RESUME_TOKEN` rakho to Mongo connector jevi key male).

## Mapping (meta DB, `sql/meta/01_rdbms_mapping_tables.sql`)

- **`meta.rdbms_table_mapping`**: `source_schema`, `source_table`, `mongo_collection`, `snapshot_mode` (INITIAL/NEVER),
  `snapshot_version`, `unmapped_column_policy` (AUTO/IGNORE), `active`. Connector aama `snapshot_status`/`snapshot_rows`
  pacha lakhe chhe.
- **`meta.rdbms_column_mapping`**: `source_column`, `mongo_key` (`a.b` = nested document), `target_type`
  (AUTO/STRING/INT/LONG/DOUBLE/DECIMAL/DATE/BOOL/JSON/OBJECTID), `include`.
- Trigger: `rdbms_table_mapping` → `meta.cdc_collection_mapping (source, destination, 'SQL', active)`, etle subscriber
  vadu mapping aapmele bharai jay chhe. Edit fakt **ek** table ma karvanu.

**Key rules** (column mapping na hoy tyare): `station_name → stationName` (`key.naming=CAMEL_CASE`).
Shuruat ma `$` nahi, `.` nahi (dot fakt nesting mate), `\0` nahi, ane `_id` fakt PK mate. PK `_id` bane chhe.
Composite PK hoy to `_id: {stationId, ownerCode}` bane. `pk.keep.as.field=true` rakho to PK normal field tarike pan rahe chhe.

**Types**: int2/int4 → Int32, int8 → Int64, numeric → Decimal128, float → Double, bool, date/timestamp/timestamptz → Date,
json/jsonb → document, array → array, bytea → Binary. Baki badha types (time, uuid, varchar2, clob, money ...) string bane.
Je value convert na thay e string tarike rahe chhe, etle ek kharab value ne lidhe row gumavati nathi.

## Juno data + navo data, kevi rite bhega thay chhe

1. Navo mapping row aave (refresh dar 30s) → table publication ma add thay chhe → snapshot plan thay chhe.
2. Live changes slot mathi continuous aave chhe.
3. Dar poll vakhte PK order ma **ek chunk** (5000 rows) vanchay chhe ane `copyingData` insert tarike jay chhe.
   Table publication ma pehla add thay chhe, ane chunk pachhi badha navo changes aave chhe, etle Kafka ma dar row no
   chhello event hammesha eni sauthi navi value hoy chhe. Ketlak rows be vaar aavi shake, pan subscriber `_id` thi lakhe chhe
   etle nuksan nathi.
4. Snapshot nu progress Kafka Connect offsets ma rahe chhe, etle restart thay to e j jagya thi aagal chale chhe.
5. Slot ne flushed LSN fakt tyare j janavay chhe jyare transaction na badha records Kafka e accept kari lidha hoy.
   Etle data loss thato nathi, ane idle hoy tyare pan WAL free thay chhe.

---

> **Local machine par aakhu end-to-end chalavvu (Kafka start, plugin jar kya mukvi, register, topic messages,
> subscriber jar, badha test cases): [docs/END_TO_END_RUN_GU.md](docs/END_TO_END_RUN_GU.md)**

## Configuration steps

### 1. Source DB (EPAS / PostgreSQL), DBA pase karavo
1. `postgresql.conf`: `wal_level = logical`, `max_replication_slots`, `max_wal_senders`, `max_slot_wal_keep_size` → **restart**.
2. `sql/source/01_source_setup.sql` chalavo: user `pgcdc` (REPLICATION), grants, publication `mongo_fmt_pub`.
3. `pg_hba.conf`: `host <sourcedb> pgcdc <connect-ip>/32 scram-sha-256`.
4. Production: `publication.manage=false` rakho, ane DBA `ALTER PUBLICATION mongo_fmt_pub ADD TABLE ...` kare.
   Motu text/jsonb hoy eva tables par `REPLICA IDENTITY FULL` karo. HA hoy to failover slots setup karo (setup script ma notes chhe).

### 2. Meta DB (silver)
```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h localhost -p 5433 -U postgres -d silver -f sql\meta\01_rdbms_mapping_tables.sql
```

### 3. Build + plugin install
```powershell
cd D:\ClaudeProjects\dataEngineeringProjects\sparkProject\rdbmsTokafka\pg-mongo-source-connector
mvn clean package
New-Item -ItemType Directory -Force C:\kafka\plugins\pg-mongo-source
Copy-Item target\pg-mongo-source-connector-1.0.0-jar-with-dependencies.jar C:\kafka\plugins\pg-mongo-source\
# Connect worker restart (plugin.path=C:/kafka/plugins), pachhi:
Invoke-RestMethod http://localhost:8083/connector-plugins | Where-Object class -like '*PgMongo*'
```

### 4. Connector register
`kafka-connect\pg-mongo-source.json` ma source/meta URL, user ane password set karo, pachhi:
```powershell
.\kafka-connect\register-connector.ps1          # create/update
.\kafka-connect\register-connector.ps1 status
```

### 5. Navo table onboard karvo
```sql
-- source DB (publication.manage=false hoy to):
ALTER PUBLICATION mongo_fmt_pub ADD TABLE public.station;
-- meta DB:
INSERT INTO meta.rdbms_table_mapping (source_schema, source_table, mongo_collection) VALUES ('public', 'station', 'sql_station');
-- optional column mapping:
INSERT INTO meta.rdbms_column_mapping (table_mapping_id, source_column, mongo_key)
SELECT id, 'city', 'address.city' FROM meta.rdbms_table_mapping WHERE source_table = 'station';
```
```js
// Mongo: subscriber kyarey collection banavto nathi
db.getSiblingDB('bronze_db').createCollection('sql_station')
```
30 second ni andar connector table pakde chhe → juno data jay chhe → pachhi live changes. Progress jova mate:
`SELECT source_table, snapshot_status, snapshot_rows, status_message FROM meta.rdbms_table_mapping;`

Table fari thi copy karvo hoy to: `UPDATE meta.rdbms_table_mapping SET snapshot_version = snapshot_version + 1 WHERE source_table='station';`

### 6. Subscriber
Subscriber ane topic e j rahe chhe (`sourceMongo_db`). Subscriber have dar message no `dbType` vanche chhe:
`RDBMS` → `db_type='SQL'` vada mapping rows, ane `dbType` na hoy (Mongo connector) → `source.db.type`.
Navu subscriber jar build karo ane restart karo.

---

## Testing steps

```powershell
# 1. unit tests (DB vagar)
mvn test

# 2. asli logical replication sathe integration test. Database zz_pgcdc_it pote banave ane drop kare.
#    Joie: wal_level=logical vado server (alag test cluster saro)
$env:PGCDC_IT_ADMIN_URL = "jdbc:postgresql://localhost:55432/postgres"; $env:PGCDC_IT_PASSWORD = ""
mvn test
```
Integration test aa badhu check kare chhe: snapshot (chunks), nested/forced type/excluded column, composite PK, insert,
update (FULL diff), delete, PK change, truncate→drop, restart pachhi koi loss ke navo snapshot nathi, chalta connector ma
navo table add thay to snapshot + live, trigger mapping, ane slot flush.

**Manual end-to-end** (demo tables):
1. Source DB: `sql\source\02_demo_tables.sql`. Meta DB: `sql\meta\02_demo_mapping.sql`. Mongo: `sql_station` ane `sql_station_owner` collections.
2. Connector register karo → topic vancho:
   `.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic sourceMongo_db --from-beginning --property print.key=true`
3. Source ma insert/update/delete karo → events juo → `bronze_db.sql_station` ma `_op`, `_deleted` juo.
4. Connector restart karo (`register-connector.ps1 restart`) → kai gumavu na joie.
5. Slot lag: `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) FROM pg_replication_slots;`

> **Windows par dhyan rakho**: local Kafka par topic delete (`kafka-topics --delete`) karvathi broker band thai jay chhe
> (log dir rename par AccessDeniedException aave chhe). Test topics delete na karo, athva broker band kari ne folder kadho.

## Settings (tunk ma)
| Key | Default | Kaam |
|---|---|---|
| `topic` | `sourceMongo_db` | badha tables mate ek j topic |
| `db.type` | `RDBMS` | `dbType` field ni value |
| `ns.db` | (source DB nu naam) | `ns.db` ni value |
| `publication.manage` | `true` | connector publication banave ane tables add kare |
| `slot.missing.policy` | `FAIL` | slot gayab thay to ubhu rahe; `RECREATE_AND_RESNAPSHOT` = navo slot + badhu fari copy |
| `snapshot.chunk.size` | `5000` | dar poll ma ketla juna rows |
| `key.format` | `DOCUMENT_KEY` | Kafka key `{"_id": pk}`, athva `RESUME_TOKEN` |
| `key.naming` | `CAMEL_CASE` | default key rule |
| `timestamp.zone` | `UTC` | `timestamp`/`date` (time zone vagar) kaya zone ma gananva |
