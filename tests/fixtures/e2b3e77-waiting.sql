BEGIN TRANSACTION;
CREATE TABLE calls(
 id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node TEXT NOT NULL,tick INTEGER NOT NULL,role TEXT NOT NULL,
 state TEXT NOT NULL,inputs TEXT NOT NULL,spec TEXT NOT NULL,outputs TEXT,actor TEXT,
 attempt INTEGER NOT NULL DEFAULT 0,lease REAL,expires REAL,error TEXT,token TEXT);
INSERT INTO "calls" VALUES('c948a57cbd039628b712a9075f4be207020c7c00fac27fbf59b5d4650e741e7c','legacy-run','reviewer',0,'human','pending','{"reading":1.5}','{"kind":"human","response_schema":{"additionalProperties":false,"properties":{"answer":{"type":"boolean"}},"type":"object"}}',NULL,NULL,0,NULL,NULL,NULL,NULL);
CREATE TABLE deliveries(
 run_id TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id,id));
INSERT INTO "deliveries" VALUES('legacy-run','sha256:7c2c6c99b376e55d2d3f9fd97d3a0dc1d8168e13cbb0144482aabeb5529dbce6','{"evidence_ids":["lab-source-a"],"id":"sha256:7c2c6c99b376e55d2d3f9fd97d3a0dc1d8168e13cbb0144482aabeb5529dbce6","parents":["lab-source-a"],"payload":1.5,"provenance":{"input_digests":["sha256:4c0a935ae9f267de634661490e392603a8f12dfb98e326ae780f31f990ca40ea"],"reducer":"single","routes":[0],"sources":["instrument.reading"],"topology_digest":"sha256:3d375d28b5fb1b056bcf5afb0e17b3830dff3cbfd5c76c1edd5d4de008e8630d"},"run_id":"legacy-run","schema":"gnn-delivery/v1","source":"instrument.reading","target":"reviewer.reading","tick":0}');
CREATE TABLE emissions(
 run_id TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id,id));
INSERT INTO "emissions" VALUES('legacy-run','lab-source-a','{"id":"lab-source-a","payload":1.5,"run_id":"legacy-run","source":"instrument.reading","tick":0}');
CREATE TABLE events(
 seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL, data TEXT NOT NULL, created REAL NOT NULL, checksum TEXT NOT NULL);
INSERT INTO "events" VALUES(1,'legacy-run','run.created','{"workflow_sha256":"1a4c95f03a9c81827f3ac24530a43fb756d58c165f6fa1c1b4db7ca0ed0fd7ab"}',1797025202.459156,'f40bb384f6691717d29924646e68b73036732416454cf6534c31481dcedf6c68');
INSERT INTO "events" VALUES(2,'legacy-run','message.seeded','{"digest":"4c0a935ae9f267de634661490e392603a8f12dfb98e326ae780f31f990ca40ea","id":"lab-source-a"}',1797025202.4593463,'7fdca034616987cf5f2df27d5e7ff6e761835bb2d7d9322aa72c5cf72699f0f0');
INSERT INTO "events" VALUES(3,'legacy-run','call.created','{"call":"c948a57cbd039628b712a9075f4be207020c7c00fac27fbf59b5d4650e741e7c","input_messages":{"sha256:7c2c6c99b376e55d2d3f9fd97d3a0dc1d8168e13cbb0144482aabeb5529dbce6":"6bdfe60c0dad77cf64c7416af65652befcac2c97ef0d65f7a1aedf0f481dfde4"},"inputs":{"reading":1.5},"participant":"reviewer","tick":0}',1797025202.5368726,'92784a13fb1864fceb8dd07eb6620cf2414dcf9a14a41e394dbe89f3bd543693');
INSERT INTO "events" VALUES(4,'legacy-run','run.waiting','{}',1797025202.5370042,'ce3321078176ff2c016fce60a4ec77a101895064ce6375c6e66fa463f78b3f89');
CREATE TABLE runs(
 id TEXT PRIMARY KEY, hash TEXT NOT NULL, workflow TEXT NOT NULL, state TEXT NOT NULL);
INSERT INTO "runs" VALUES('legacy-run','1a4c95f03a9c81827f3ac24530a43fb756d58c165f6fa1c1b4db7ca0ed0fd7ab','{"adapters":{"reviewer":{"kind":"human","response_schema":{"additionalProperties":false,"properties":{"answer":{"type":"boolean"}},"type":"object"}}},"assets":{},"initial":[{"id":"lab-source-a","payload":1.5,"source":"instrument.reading"}],"max_parallel":4,"max_ticks":100,"schema":"gnn-workflow/v1","topology":{"participants":[{"id":"instrument","ports":{"reading":{"direction":"out","schema":"number"}}},{"id":"reviewer","ports":{"answer":{"direction":"out","schema":"boolean"},"reading":{"direction":"in","schema":"number"}}}],"routes":[{"from":"instrument.reading","to":"reviewer.reading"}],"schema":"gnn-topology/v1"}}','waiting');
CREATE TABLE stages(
 run_id TEXT NOT NULL,tick INTEGER NOT NULL,node TEXT NOT NULL,PRIMARY KEY(run_id,tick,node));
INSERT INTO "stages" VALUES('legacy-run',0,'reviewer');
CREATE INDEX calls_run ON calls(run_id,state);
CREATE INDEX events_run ON events(run_id,seq);
COMMIT;
