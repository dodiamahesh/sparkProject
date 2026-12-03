# PostgreSQL → Kafka → MongoDB: End-to-End Run અને Testing (Step by Step)

આ document માં **શરૂઆતથી અંત સુધી** બધું છે: PostgreSQL તૈયાર કરવું, Kafka start કરવું, plugin ની jar ક્યાં મૂકવી,
connector register કરવો, topic માં messages જોવા, subscriber jar ચલાવવી અને બધા test cases.

```
PostgreSQL 18 (5433, sourcedb)                       meta tables (5433, silver)
   │ logical replication (slot mongo_fmt_slot)            │ mapping
   ▼                                                      ▼
Kafka Connect (8083) ── pg-mongo-source plugin ───────────┘
   │  Mongo change-event JSON  ("dbType": "RDBMS", ns.coll = table)
   ▼
Kafka topic sourceMongo_db  ◄── mongo-cdc-db-source (MongoDB connector, એ જ topic)
   ▼
mongo-cdc-subscriber (Java jar) ──► MongoDB bronze_db.sql_station, sql_station_owner
```

| નામ | Value |
|---|---|
| Source DB | `localhost:5433 / sourcedb` (demo tables `station`, `station_owner`) |
| Meta DB | `localhost:5433 / silver` (schema `meta`) |
| Kafka broker | `localhost:9092` |
| Kafka Connect REST | `http://localhost:8083` |
| Plugin folder | `C:\kafka\plugins\pg-mongo-source\` |
| Topic | `sourceMongo_db` (DLQ: `cdc-dlq`) |
| Connector નામ | `pg-mongo-source` |
| Slot / Publication | `mongo_fmt_slot` / `mongo_fmt_pub` |
| Target | MongoDB `bronze_db` |

### Terminals

| Terminal | શું ચાલે છે | ખુલ્લું રાખો? |
|---|---|---|
| #1 | Kafka broker | ✅ હા |
| #2 | Kafka Connect | ✅ હા |
| #3 | Subscriber (Java jar) | ✅ હા |
| #4 | Topic messages જોવા (console consumer) | ✅ testing વખતે |
| #5 | બાકીના commands (psql, register, mongosh) | |

બધા commands **Windows PowerShell** ના છે. દરેક નવી PowerShell માં psql માટે આ એક વાર લખો:
```powershell
$psql = "C:\Program Files\PostgreSQL\18\bin\psql.exe"
$env:PGPASSWORD = "root"
$conn = "D:\ClaudeProjects\dataEngineeringProjects\sparkProject\rdbmsTokafka\pg-mongo-source-connector"
$sub  = "D:\ClaudeProjects\dataEngineeringProjects\sparkProject\mongoKafkaConnectorDemo"
```

---

## ભાગ A: એક વાર ની તૈયારી (પહેલી વાર જ)

### A1. PostgreSQL માં logical replication ચાલુ કરો **(Admin PowerShell)**

અત્યારે `wal_level = replica` છે. Plugin ને `logical` જોઈએ. આ setting **restart પછી જ** લાગુ થાય છે.
```powershell
& $psql -h localhost -p 5433 -U postgres -d postgres -c "ALTER SYSTEM SET wal_level = 'logical';"
Restart-Service postgresql-x64-18
& $psql -h localhost -p 5433 -U postgres -d postgres -Atc "SHOW wal_level; SHOW max_replication_slots; SHOW max_wal_senders;"
```
➡️ `logical`, `10`, `10` આવવા જોઈએ.

> `ALTER SYSTEM` આ setting `postgresql.auto.conf` માં લખે છે. પાછું કરવું હોય તો `ALTER SYSTEM RESET wal_level;` + restart.
> Restart વખતે silver/gold DB વાપરતા બીજા programs થોડી સેકન્ડ માટે disconnect થશે.

### A2. Source database અને demo tables
```powershell
& $psql -h localhost -p 5433 -U postgres -d postgres -c "CREATE DATABASE sourcedb;"
& $psql -h localhost -p 5433 -U postgres -d sourcedb -f "$conn\sql\source\02_demo_tables.sql"
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT station_id, station_name, city FROM station ORDER BY 1;"
```
➡️ 3 stations (Ahmedabad Central, Surat Ring Road, Rajkot Highway). `station_owner` માં 2 rows છે.

> Local માં `postgres` superuser વાપરીએ છીએ, એટલે publication અને slot connector પોતે બનાવે છે (`publication.manage=true`).
> Production (EPAS) માટે અલગ user `pgcdc` અને DBA નું setup છે: `sql\source\01_source_setup.sql` (ભાગ H).

### A3. Meta tables (silver)

ક્રમ મહત્વનો છે. પહેલાં subscriber ના 2 tables, પછી connector ના 2 tables.
```powershell
# subscriber: collection mapping + duplicate rule / duplicate record tables
& $psql -h localhost -p 5433 -U postgres -d silver -f "$sub\sample-data\00_cdc_collection_mapping.sql"
& $psql -h localhost -p 5433 -U postgres -d silver -f "$sub\sample-data\00_cdc_duplicate_rule.sql"
# connector: rdbms_table_mapping + rdbms_column_mapping + sync trigger
& $psql -h localhost -p 5433 -U postgres -d silver -f "$conn\sql\meta\01_rdbms_mapping_tables.sql"
# demo mapping: station -> sql_station, station_owner -> sql_station_owner (+ column mapping)
& $psql -h localhost -p 5433 -U postgres -d silver -f "$conn\sql\meta\02_demo_mapping.sql"
```
> `00_cdc_collection_mapping.sql` station rows ને `active = FALSE` થી નાખે છે. પછી `02_demo_mapping.sql` નો trigger એને `TRUE` કરે છે.
> પછીથી `00_...sql` ફરી ચલાવો તો station પાછા inactive થઈ જશે. ત્યારે `02_demo_mapping.sql` પણ ફરી ચલાવો.

ચકાસો (trigger એ subscriber નું mapping ભરી દીધું છે?):
```powershell
& $psql -h localhost -p 5433 -U postgres -d silver -c "SELECT source, destination, db_type, active FROM meta.cdc_collection_mapping WHERE db_type = 'SQL';"
```
➡️
```
    source     |    destination    | db_type | active
---------------+-------------------+---------+--------
 station       | sql_station       | SQL     | t
 station_owner | sql_station_owner | SQL     | t
```

Demo column mapping (`02_demo_mapping.sql`):

| Column | Mongo key | નોંધ |
|---|---|---|
| `station_id` (PK) | `_id` + `stationId` | PK |
| `station_name` | `name` | બીજું નામ |
| `city`, `pincode` | `address.city`, `address.pincode` | nested document |
| `capacity_kw` | `capacityKw` | `DOUBLE` (Decimal128 નહીં) |
| `station_owner.notes` | (નથી) | `include = false` |
| બાકીના | default rule | `is_active → isActive`, `opened_on → openedOn` |

### A4. MongoDB માં destination collections

Subscriber **ક્યારેય collection બનાવતો નથી**, એટલે પહેલેથી બનાવો:
```powershell
mongosh "mongodb://localhost:27017/?replicaSet=rs0" --quiet --eval "const d = db.getSiblingDB('bronze_db'); d.createCollection('sql_station'); d.createCollection('sql_station_owner'); print(d.getCollectionNames())"
```

### A5. Plugin jar build કરો અને ક્યાં મૂકવી

```powershell
cd $conn
mvn clean package
Get-ChildItem target\*.jar
```
➡️ `target\pg-mongo-source-connector-1.0.0-jar-with-dependencies.jar` (આશરે 1.8 MB). **આ જ jar** plugin છે.

Jar ને Kafka Connect ના `plugin.path` (`C:/kafka/plugins`) ની અંદર **પોતાના folder** માં મૂકો:
```powershell
New-Item -ItemType Directory -Force C:\kafka\plugins\pg-mongo-source | Out-Null
Copy-Item "$conn\target\pg-mongo-source-connector-1.0.0-jar-with-dependencies.jar" C:\kafka\plugins\pg-mongo-source\ -Force
Get-ChildItem C:\kafka\plugins -Recurse -Filter *.jar | Select-Object FullName
```
➡️ Folder આ રીતે દેખાવું જોઈએ:
```
C:\kafka\plugins\
├── mongo-kafka-connect\mongo-kafka-connect-3.1.2-all.jar     (પહેલેથી છે)
└── pg-mongo-source\pg-mongo-source-connector-1.0.0-jar-with-dependencies.jar   (નવું)
```
> ફક્ત `-jar-with-dependencies.jar` મૂકો. સાદી `pg-mongo-source-connector-1.0.0.jar` માં PostgreSQL driver નથી.
> નવી jar મૂક્યા પછી (કે બદલ્યા પછી) **Kafka Connect restart** કરવું પડે, કારણ કે plugins start વખતે જ load થાય છે.

### A6. Subscriber jar build કરો

Subscriber હવે message નો `dbType` વાંચે છે, એટલે નવી jar જોઈએ:
```powershell
cd "$sub\mongo-cdc-subscriber"
mvn -q clean package
Get-ChildItem target\*.jar
```
➡️ `target\mongo-cdc-subscriber-1.0.0-jar-with-dependencies.jar`
> `Failed to delete ...jar` આવે તો subscriber હજુ ચાલે છે. પહેલાં Terminal #3 માં `Ctrl + C` કરો.

---

## ભાગ B: બધું start કરો (દર વખતે)

### B1. Kafka broker (Terminal #1, ખુલ્લું રાખો)
```powershell
cd C:\kafka
$env:KAFKA_HEAP_OPTS = "-Xms512m -Xmx512m"
.\bin\windows\kafka-server-start.bat .\config\server.properties
```
➡️ `Kafka Server started` દેખાય એટલે તૈયાર.

> `KAFKA_HEAP_OPTS` set કરવું **જરૂરી** છે. એ ન હોય તો script `wmic` command ચલાવે છે, જે Windows 11 માં નથી,
> અને broker start જ નથી થતો.

ચકાસો (Terminal #5):
```powershell
cd C:\kafka
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --list
```
➡️ `sourceMongo_db` અને `cdc-dlq` list માં હોવા જોઈએ. ન હોય તો બનાવો:
```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic sourceMongo_db --partitions 3 --replication-factor 1
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic cdc-dlq --partitions 1 --replication-factor 1
```
> દરેક Kafka command ની શરૂઆતમાં `ERROR Reconfiguration failed: No configuration found...` આવે છે. એ ફક્ત logging ની ચેતવણી છે. અવગણો.

### B2. Kafka Connect (Terminal #2, ખુલ્લું રાખો)
```powershell
cd C:\kafka
$env:KAFKA_HEAP_OPTS = "-Xms512m -Xmx768m"
.\bin\windows\connect-distributed.bat .\config\connect-distributed-de.properties
```
➡️ 30–60 સેકન્ડ પછી `Kafka Connect started`.

Plugin load થયો? (Terminal #5)
```powershell
(Invoke-RestMethod http://localhost:8083/connector-plugins) | Select-Object class, version
```
➡️ આ line દેખાવી જોઈએ:
```
com.de.pgcdc.PgMongoSourceConnector             1.0.0
com.mongodb.kafka.connect.MongoSourceConnector  3.1.2
```
> ન દેખાય તો: jar ખોટા folder માં છે, `-jar-with-dependencies` વગરની jar મૂકી છે, અથવા jar મૂક્યા પછી Connect restart નથી કર્યું.
> Connect ના log માં `Added plugin 'com.de.pgcdc.PgMongoSourceConnector'` શોધો.

### B3. Connector register કરો (Terminal #5)

Config file: `kafka-connect\pg-mongo-source.json` (local values પહેલેથી set છે: `sourcedb`, `silver`, `postgres/root`).
```powershell
cd $conn
.\kafka-connect\register-connector.ps1
```
➡️
```
applied pg-mongo-source
pg-mongo-source      connector=RUNNING  tasks=RUNNING
```
> `running scripts is disabled` આવે તો એક વાર: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`
>
> Script વગર (curl/REST સીધું):
> ```powershell
> Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/pg-mongo-source/config -ContentType "application/json" -InFile "$conn\kafka-connect\pg-mongo-source.json"
> Invoke-RestMethod http://localhost:8083/connectors/pg-mongo-source/status | ConvertTo-Json -Depth 5
> ```

Connector એ source માં શું બનાવ્યું એ ચકાસો:
```powershell
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT slot_name, plugin, active FROM pg_replication_slots;"
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT pubname, schemaname, tablename FROM pg_publication_tables;"
& $psql -h localhost -p 5433 -U postgres -d silver -c "SELECT source_table, snapshot_status, snapshot_rows, status_message FROM meta.rdbms_table_mapping;"
```
➡️ Slot `mongo_fmt_slot` (`pgoutput`, `active = t`), publication માં 2 tables, અને snapshot:
```
 source_table  | snapshot_status | snapshot_rows |    status_message
---------------+-----------------+---------------+-----------------------
 station       | DONE            |             3 | existing rows copied
 station_owner | DONE            |             2 | existing rows copied
```

### B4. Topic માં messages જુઓ (Terminal #4, ખુલ્લું રાખો)

બધા messages (Mongo connector + RDBMS બંને, કારણ કે topic એક જ છે):
```powershell
cd C:\kafka
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic sourceMongo_db --from-beginning --formatter-property print.key=true --formatter-property print.partition=true
```
**ફક્ત RDBMS ના** messages:
```powershell
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic sourceMongo_db --from-beginning --formatter-property print.key=true | Select-String '"dbType": "RDBMS"'
```
**ફક્ત નવા** messages (start પછીના), live testing માટે: `--from-beginning` કાઢી નાખો.

➡️ Snapshot (જૂનો data) નો message આવો દેખાશે (`copyingData: true`, `wallTime` નથી):
```json
{"_id": {"$numberInt": "1"}}	{"_id": {"_id": {"$numberInt": "1"}, "copyingData": true}, "operationType": "insert",
 "fullDocument": {"_id": {"$numberInt": "1"}, "stationId": {"$numberInt": "1"}, "name": "Ahmedabad Central",
   "address": {"city": "Ahmedabad", "pincode": "380001"}, "capacityKw": {"$numberDouble": "150.5"}, "isActive": true,
   "openedOn": {"$date": {"$numberLong": "1705276800000"}}, "createdAt": {"$date": {"$numberLong": "1795629481110"}},
   "tags": ["fast", "ccs2"], "extra": {"floors": {"$numberInt": "2"}, "parking": true}},
 "ns": {"db": "sourcedb", "coll": "station"}, "documentKey": {"_id": {"$numberInt": "1"}}, "dbType": "RDBMS"}
```
પહેલો ભાગ (tab પહેલાં) = Kafka **key** `{"_id": pk}`. એક row ના બધા events એક જ partition માં જાય છે.

ચકાસો:
- [ ] `ns.coll` = table નું નામ (`station`, `station_owner`), `ns.db` = `sourcedb`
- [ ] `"dbType": "RDBMS"` છે
- [ ] `name`, `address.city` mapping પ્રમાણે છે, અને `station_owner` ના message માં `notes` નથી
- [ ] `station_owner` નો `_id` document છે: `{"stationId": 1, "ownerCode": "OWN-01"}` (composite PK)

### B5. Subscriber jar ચલાવો (Terminal #3, ખુલ્લું રાખો)
```powershell
cd "$sub\mongo-cdc-subscriber"
java -jar target\mongo-cdc-subscriber-1.0.0-jar-with-dependencies.jar src\main\resources\subscriber.properties
```
➡️ Start log માં બંને પ્રકારના mappings:
```
Collection mapping from meta.cdc_collection_mapping (messages without dbType = NOSQL):
  NOSQL customers -> customers
  ...
  SQL station -> sql_station
  SQL station_owner -> sql_station_owner
Reading topic 'sourceMongo_db' and writing to database 'bronze_db'
sql_station: 3 writes (matched=0, inserted=3)
sql_station_owner: 2 writes (matched=0, inserted=2)
```

### B6. MongoDB માં result (Terminal #5)
```powershell
mongosh "mongodb://localhost:27017/?replicaSet=rs0" --quiet --eval "const d = db.getSiblingDB('bronze_db'); printjson(d.sql_station.find().sort({_id: 1}).toArray()); printjson(d.sql_station_owner.find().toArray())"
```
➡️ 3 station documents. દરેકમાં mapping પ્રમાણે fields + subscriber ના metadata fields `_op`, `_deleted`, `_source_ts`, `_ingested_at`.

**અહીં સુધી આવ્યું એટલે end-to-end ચાલે છે.** હવે test cases.

---

## ભાગ C: Live change test cases

દરેક test: Terminal #5 માં SQL ચલાવો → Terminal #4 માં message જુઓ → Terminal #3 માં subscriber log → Mongo ચકાસો.
SQL ચલાવવા માટે:
```powershell
function src($q) { & $psql -h localhost -p 5433 -U postgres -d sourcedb -c $q }
function bronze($js) { mongosh "mongodb://localhost:27017/?replicaSet=rs0" --quiet --eval "const d = db.getSiblingDB('bronze_db'); $js" }
```
> PowerShell માં `$` ને escape કરવા backtick (`` ` ``) વપરાય છે, backslash નહીં (C5 માં `` `$in ``).
> SQL/JS ની અંદર double quote (`"`) ન વાપરો. Windows PowerShell 5.1 એને native program સુધી બરાબર પહોંચાડતું નથી.

### C1. INSERT
```powershell
src "INSERT INTO station (station_id, station_name, city, pincode, capacity_kw) VALUES (4, 'Vadodara', 'Vadodara', '390001', 75.25);"
bronze "printjson(d.sql_station.findOne({_id: 4}))"
```
➡️ Topic: `"operationType": "insert"`, `_id: {"_data": "..."}`, `wallTime` હોય. Mongo: `_id: 4`, `name: 'Vadodara'`, `_op: 'insert'`.

### C2. UPDATE
```powershell
src "UPDATE station SET station_name = 'Ahmedabad Main' WHERE station_id = 1;"
bronze "printjson(d.sql_station.findOne({_id: 1}, {name: 1, _op: 1}))"
```
➡️ Topic: `"operationType": "update"` + આખો `fullDocument` + `updateDescription`. Mongo: `name: 'Ahmedabad Main'`, `_op: 'update'`.

### C3. UPDATE, REPLICA IDENTITY FULL table (ફક્ત બદલાયેલું field)
```powershell
src "UPDATE station_owner SET share_pct = 55 WHERE station_id = 1 AND owner_code = 'OWN-01';"
```
➡️ Topic: `"updatedFields": {"sharePct": {"$numberDecimal": "55.00"}}` (ફક્ત એક field). Mongo: `sharePct: Decimal128('55.00')`.

### C4. DELETE (soft delete)
```powershell
src "DELETE FROM station WHERE station_id = 2;"
bronze "printjson(d.sql_station.findOne({_id: 2}, {name: 1, _op: 1, _deleted: 1}))"
```
➡️ Topic: `"operationType": "delete"`, `fullDocument` નથી. Mongo: document **રહે છે**, `_deleted: true`, `_op: 'delete'`.

### C5. Primary key બદલાય
```powershell
src "UPDATE station SET station_id = 30 WHERE station_id = 3;"
bronze "printjson(d.sql_station.find({_id: {`$in: [3, 30]}}, {_op: 1, _deleted: 1}).toArray())"
```
➡️ Topic માં 2 messages: `_id 3` નો `delete` અને `_id 30` નો `insert`. Mongo: `3` → `_deleted: true`, `30` → નવો document.

### C6. Transaction (ઘણા changes એક સાથે)
```powershell
src "BEGIN; INSERT INTO station (station_id, station_name) VALUES (5, 'Bhavnagar'); UPDATE station SET city = 'Bhavnagar' WHERE station_id = 5; COMMIT;"
```
➡️ 2 messages, બંનેનો `wallTime` એક જ (commit time). `_data` નો છેલ્લો ભાગ (sequence) `...01`, `...02`.

### C7. Rollback (કંઈ ન આવવું જોઈએ)
```powershell
src "BEGIN; INSERT INTO station (station_id, station_name) VALUES (99, 'Rollback test'); ROLLBACK;"
```
➡️ Topic માં **કોઈ message નહીં** (logical replication ફક્ત commit થયેલા changes મોકલે છે).

### C8. Types ચકાસો (array, jsonb, date, NULL)
```powershell
src "INSERT INTO station (station_id, station_name, opened_on, tags, extra) VALUES (6, 'Jamnagar', '2025-03-01', ARRAY['ac','dc'], jsonb_build_object('floors', 3, 'ev', jsonb_build_array(1, 2)));"
bronze "printjson(d.sql_station.findOne({_id: 6}))"
```
➡️ `openedOn: ISODate('2025-03-01T00:00:00Z')`, `tags: ['ac','dc']`, `extra: {floors: 3, ev: [1, 2]}`, `capacityKw: null`.

---

## ભાગ D: નવો table ચાલુ connector માં ઉમેરો (જૂનો data + નવો data)

Connector **restart કર્યા વગર** નવો table પકડે છે (દર 30 સેકન્ડે mapping ફરી વાંચે છે).

```powershell
# 1. source માં table + જૂના rows
src "CREATE TABLE station_type (type_code VARCHAR(10) PRIMARY KEY, type_name TEXT, max_kw INT); INSERT INTO station_type VALUES ('FAST','Fast charger',150), ('SLOW','Slow charger',22), ('AC','AC',7);"

# 2. Mongo માં destination collection
bronze "d.createCollection('sql_station_type')"

# 3. mapping row (trigger subscriber નું mapping પણ ભરે છે)
& $psql -h localhost -p 5433 -U postgres -d silver -c "INSERT INTO meta.rdbms_table_mapping (source_schema, source_table, mongo_collection) VALUES ('public', 'station_type', 'sql_station_type');"

# 4. 30 સેકન્ડ રાહ જુઓ, પછી
& $psql -h localhost -p 5433 -U postgres -d silver -c "SELECT source_table, snapshot_status, snapshot_rows FROM meta.rdbms_table_mapping WHERE source_table = 'station_type';"
bronze "printjson(d.sql_station_type.find().toArray())"
```
➡️ Connect log: `public.station_type added to publication mongo_fmt_pub` → `snapshot of the existing rows planned` → `snapshot done, 3 row(s)`.
Status `DONE / 3`. Mongo માં 3 documents (`_id: 'FAST'`...).

હવે live change:
```powershell
src "INSERT INTO station_type VALUES ('DC', 'DC fast', 60);"
```
➡️ `insert` message (`copyingData` વગર), Mongo માં 4 documents.

Table ફરીથી આખો copy કરવો હોય તો:
```powershell
& $psql -h localhost -p 5433 -U postgres -d silver -c "UPDATE meta.rdbms_table_mapping SET snapshot_version = snapshot_version + 1 WHERE source_table = 'station_type';"
```

---

## ભાગ E: Failure / restart tests (data loss નથી થતો ને?)

### E1. Connect બંધ હોય ત્યારે થયેલા changes
1. Terminal #2 માં `Ctrl + C` (Kafka Connect બંધ).
2. Change કરો:
   ```powershell
   src "INSERT INTO station (station_id, station_name) VALUES (7, 'Junagadh'); UPDATE station SET city = 'Surat' WHERE station_id = 4;"
   ```
3. Slot change રાખી મૂકે છે (connector બંધ છે, એટલે lag વધે છે):
   ```powershell
   & $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"
   ```
   ➡️ `active = f`, `lag` > 0.
4. Connect ફરી start (B2). ➡️ બંને changes topic માં આવે, **snapshot ફરી નથી થતો** (log માં `snapshot planned` નહીં), અને `lag` પાછો ~0 થાય.

### E2. Connector restart
```powershell
cd $conn
.\kafka-connect\register-connector.ps1 restart
```
➡️ `RUNNING`. છેલ્લો transaction ફરી આવી શકે (at-least-once). Subscriber `_id` થી લખે છે, એટલે Mongo માં duplicate નહીં બને.

### E3. Subscriber બંધ હોય ત્યારે
Terminal #3 માં `Ctrl + C` → change કરો → subscriber ફરી ચલાવો (B5). ➡️ Kafka માં રાહ જોતા messages લખાઈ જાય છે.
```powershell
cd C:\kafka
.\bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group mongo-cdc-subscriber
```
➡️ બધા partitions માં `LAG = 0`.

### E4. Mapping ન હોય ત્યારે DLQ
```powershell
# subscriber mapping બંધ કરો (connector ચાલુ રહે છે)
& $psql -h localhost -p 5433 -U postgres -d silver -c "UPDATE meta.cdc_collection_mapping SET active = false WHERE source = 'station' AND db_type = 'SQL';"
src "INSERT INTO station (station_id, station_name) VALUES (8, 'DLQ test');"
cd C:\kafka
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic cdc-dlq --from-beginning --formatter-property print.headers=true
# પાછું ચાલુ
& $psql -h localhost -p 5433 -U postgres -d silver -c "UPDATE meta.cdc_collection_mapping SET active = true WHERE source = 'station' AND db_type = 'SQL';"
```
➡️ Subscriber log: `No active SQL mapping for source 'station'`. Message `cdc-dlq` માં જાય છે (header `error`).

> `meta.cdc_collection_mapping` સીધું બદલવાને બદલે સામાન્ય રીતે `rdbms_table_mapping.active` બદલો. Trigger બંનેને sync રાખે છે,
> અને connector પણ એ table ના events મોકલવાનું બંધ કરે છે.

---

## ભાગ F: Monitoring commands (ગમે ત્યારે)

```powershell
# connector + task state (FAILED હોય તો error ની પહેલી line)
cd $conn; .\kafka-connect\register-connector.ps1 status

# FAILED હોય તો આખી error
(Invoke-RestMethod http://localhost:8083/connectors/pg-mongo-source/status).tasks[0].trace

# snapshot progress
& $psql -h localhost -p 5433 -U postgres -d silver -c "SELECT source_table, snapshot_status, snapshot_rows, snapshot_started_at, snapshot_finished_at, status_message FROM meta.rdbms_table_mapping ORDER BY id;"

# slot lag (WAL કેટલો રોકી રાખ્યો છે), connector ચાલુ હોય ત્યારે ~0 હોવું જોઈએ
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT slot_name, active, confirmed_flush_lsn, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"

# subscriber lag
cd C:\kafka; .\bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group mongo-cdc-subscriber

# topic માં કુલ messages (partition દીઠ છેલ્લો offset)
.\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic sourceMongo_db
```

---

## ભાગ G: Problem આવે તો

| દેખાય છે | કારણ | ઉકેલ |
|---|---|---|
| Broker start નથી થતો, `'wmic' is not recognized` | `KAFKA_HEAP_OPTS` set નથી | B1 પ્રમાણે `$env:KAFKA_HEAP_OPTS` પહેલાં set કરો |
| `connector-plugins` માં `PgMongoSourceConnector` નથી | jar ખોટા folder માં / ખોટી jar / Connect restart નથી કર્યું | A5, પછી Connect restart |
| Task FAILED: `logical decoding requires wal_level >= logical` | A1 બાકી છે | A1 + PostgreSQL restart |
| Task FAILED: `Replication slot 'mongo_fmt_slot' is missing, but this connector already has offsets` | Slot drop થયો / DB બદલાયો | ભાગ I (reset) જુઓ |
| Task FAILED: `replication slot "mongo_fmt_slot" is active for PID ...` | બીજું કોઈ (જૂનો connector) slot વાંચે છે | એક જ connector રાખો, અથવા `slot.name` બદલો |
| `snapshot_status = FAILED`, `has no primary key` | table માં PK નથી | PK ઉમેરો (PK વગરનો table publication માં **ઉમેરાતો નથી**, નહીં તો source માં UPDATE/DELETE fail થાય) |
| `snapshot_status = FAILED`, `does not exist` | schema/table નામ ખોટું | `rdbms_table_mapping` સુધારો |
| Subscriber: `No active SQL mapping for source ...` → DLQ | `cdc_collection_mapping` માં SQL row નથી / inactive | trigger: `rdbms_table_mapping` માં row active રાખો |
| Subscriber: `Destination collection ... does not exist` → DLQ | Mongo collection બનાવ્યું નથી | A4 / `createCollection` |
| Subscriber start: `Cannot read the collection mapping table` | silver માં meta tables નથી | A3 |
| Messages topic માં છે પણ subscriber કંઈ લખતો નથી | જૂની subscriber jar (dbType સમજતી નથી, NOSQL mapping શોધે છે) | A6 ફરી build + restart |
| `mvn package`: `Failed to delete ...jar` | jar વપરાય છે (Connect / subscriber ચાલુ) | એ process બંધ કરો, પછી build |

> ⚠️ **Windows પર Kafka topic ક્યારેય delete ન કરો** (`kafka-topics --delete`). Folder rename `AccessDeniedException` થી fail થાય છે
> અને આખો broker બંધ થઈ જાય છે (`Shutdown broker because all log dirs ... have failed`). થઈ જાય તો: broker બંધ હોય ત્યારે
> `C:\kafka-data\kraft-combined-logs\<topic>-*` folders કાઢો, પછી B1.

---

## ભાગ H: Production (EDB EPAS) માં શું બદલાય

1. DBA: `wal_level = logical`, `max_slot_wal_keep_size`, restart. પછી `sql\source\01_source_setup.sql` (user `pgcdc` REPLICATION, grants, publication, `pg_hba.conf`).
2. `pg-mongo-source.json` માં:
   - `source.jdbc.url` = `jdbc:postgresql://<epas-host>:5444/<db>`, `source.jdbc.user` = `pgcdc`
   - `publication.manage` = `false` (DBA `ALTER PUBLICATION mongo_fmt_pub ADD TABLE ...` કરે છે)
   - password JSON માં ન રાખવો હોય તો Connect ના config provider (`FileConfigProvider`) વાપરો
3. મોટા text/jsonb columns વાળા tables પર `REPLICA IDENTITY FULL`.
4. HA/failover: EPAS 17 માં failover slots, જૂના versions માં `pg_failover_slots`. Failover પછી slot ન મળે તો connector જાણી જોઈને **બંધ** રહે છે (`slot.missing.policy=FAIL`).
5. Slot lag પર alert (ભાગ F નો query).

---

## ભાગ I: Reset / બધું નવેસરથી (testing પછી)

Connector delete કરવાથી **slot રહી જાય છે**, અને slot WAL રોકી રાખે છે (disk ભરાય). એટલે slot પણ કાઢો:
```powershell
cd $conn; .\kafka-connect\register-connector.ps1 delete
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "SELECT pg_drop_replication_slot('mongo_fmt_slot');"
& $psql -h localhost -p 5433 -U postgres -d sourcedb -c "DROP PUBLICATION IF EXISTS mongo_fmt_pub;"
```
ફરી શરૂઆતથી ચલાવવું હોય (snapshot પણ ફરી):
- Kafka Connect connector નું નામ યાદ રાખે છે (offsets `connect-offsets` topic માં રહે છે). એ જ નામથી ફરી register કરો તો
  connector જૂના offsets જોશે, પણ slot નહીં મળે, એટલે `FAIL` થશે.
- એટલે ફરી register કરતાં પહેલાં **એક** કરો:
  - `pg-mongo-source.json` માં `"slot.missing.policy": "RECREATE_AND_RESNAPSHOT"` મૂકો (નવો slot + બધા tables ફરી copy), **અથવા**
  - `register-connector.ps1` માં `$name` બદલો (દા.ત. `pg-mongo-source-v2`), એટલે નવા offsets.

Mongo માં test data કાઢવો હોય તો:
```powershell
bronze "d.sql_station.deleteMany({}); d.sql_station_owner.deleteMany({}); d.sql_station_type.deleteMany({})"
```
PostgreSQL `wal_level` પાછું `replica` કરવું હોય તો **પહેલાં બધા slots drop કરો**, પછી `ALTER SYSTEM RESET wal_level;` + restart.

---

## Checklist

- [ ] A1 `wal_level = logical` (restart પછી)
- [ ] A2 `sourcedb` + demo tables
- [ ] A3 meta tables (4 scripts, આ જ ક્રમમાં)
- [ ] A4 `bronze_db.sql_station`, `sql_station_owner`
- [ ] A5 plugin jar → `C:\kafka\plugins\pg-mongo-source\`
- [ ] A6 subscriber jar ફરી build
- [ ] B1 broker (`KAFKA_HEAP_OPTS` સાથે) → B2 Connect → plugin list માં
- [ ] B3 register → `RUNNING`, snapshot `DONE`
- [ ] B4 topic માં `"dbType": "RDBMS"` messages
- [ ] B5 subscriber → B6 Mongo માં documents
- [ ] C1–C8, D, E1–E4 tests
