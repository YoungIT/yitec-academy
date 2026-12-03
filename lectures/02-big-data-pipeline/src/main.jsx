import React, { createContext, useContext, useEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { createRoot } from 'react-dom/client'
import '@fontsource/ibm-plex-sans/400.css'
import '@fontsource/ibm-plex-sans/500.css'
import '@fontsource/ibm-plex-sans/600.css'
import '@fontsource/ibm-plex-sans/700.css'
import '@fontsource/ibm-plex-mono/400.css'
import '@fontsource/ibm-plex-mono/500.css'
import './style.css'
import heroIngest from '../assets/hero-ingest.webp'
import heroKafka from '../assets/hero-kafka.webp'
import heroProcess from '../assets/hero-process.webp'
import heroDemo from '../assets/hero-demo.webp'

const sources = {
  kafkaUpgrade: ['Kafka 4.0 upgrade notes', 'https://kafka.apache.org/40/getting-started/upgrade/'],
  spark4Changes: ['Spark 4.0 and 4.1 breaking changes', 'https://datadriven.io/blog/apache-spark-40-and-41-breaking-changes-for-data-engineers'],
  kafkaRetention: ['Kafka retention explained', 'https://www.confluent.io/learn/kafka-retention/'],
  medallionAnswers: ['Medallion architecture (Databricks answers)', 'https://answers.databricks.com/medallion-bronze-silver-gold-architecture'],
  spark40: ['Introducing Apache Spark 4.0', 'https://www.databricks.com/blog/introducing-apache-spark-40'],
  bigDataDef: ['Big data definitions', 'https://arxiv.org/pdf/1512.06000'],
  laney: ['Doug Laney interview', 'https://www.kdnuggets.com/2018/01/exclusive-interview-doug-laney-big-data-infonomics.html'],
  fiveVs: ['Big data computing survey', 'https://arxiv.org/pdf/1712.05233'],
  kafkaIntro: ['Kafka introduction', 'https://kafka.apache.org/intro/'],
  avro: ['Apache Avro', 'https://avro.apache.org/docs/1.10.0/'],
  protobuf: ['Protocol Buffers', 'https://protobuf.dev/overview/'],
  serialization: ['Avro vs Protobuf vs JSON', 'https://risingwave.com/blog/avro-vs-protobuf-vs-json-streaming/'],
  cdc: ['Kafka CDC guide', 'https://factorhouse.io/articles/kafka-cdc-change-data-capture/'],
  kraft: ['Kafka 4.0 without ZooKeeper', 'https://www.jusdb.com/blog/kafka-4-kraft-migration-cdc-pipelines'],
  offsets: ['Kafka auto offset reset', 'https://www.confluent.io/learn/kafka-auto-reset/'],
  retentionPolicy: ['Kafka retention policy', 'https://acemq.com/blogs/kafka-retention-policy/'],
  lakeVsWarehouse: ['Data lake vs warehouse on AWS', 'https://builder.aws.com/content/3KHIFewRpaYvQWxMlY4IFmxPPnj/data-lake-vs-data-warehouse-on-aws-when-should-you-use-each'],
  schemaOnRead: ['Lake vs warehouse in AWS', 'https://repost.aws/questions/QUW8xDE6aXTYu7hbhX9LkTWg/key-differences-between-data-lake-and-data-warehouse-in-aws'],
  lakehouse: ['Warehouse vs lake vs lakehouse', 'https://www.latentview.com/data-engineering/data-warehouse-vs-data-lake-vs-data-lakehouse/'],
  convergence: ['Delta Lake & Iceberg convergence', 'https://www.capitalone.com/tech/cloud/lakehouse-format-convergence-delta-lake-iceberg/'],
  medallion: ['Medallion lakehouse architecture', 'https://docs.databricks.com/aws/en/lakehouse/medallion'],
  hdfs: ['HDFS architecture', 'https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html'],
  minio: ['MinIO in maintenance mode', 'https://bizety.com/2025/12/06/minio-in-maintenance-mode-open-source-alternatives/'],
  sparkCluster: ['Spark cluster mode overview', 'https://spark.apache.org/docs/latest/cluster-overview.html'],
  sparkNew: ['What’s new in Spark 4.x', 'https://answers.databricks.com/new-apache-spark'],
  streamingGuide: ['Structured Streaming guide', 'https://spark.apache.org/docs/latest/streaming/index.html'],
  sparkKafka: ['Spark + Kafka integration', 'https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html'],
  watermark: ['Watermarks and late data', 'https://spark.apache.org/docs/3.5.9/structured-streaming-programming-guide.html'],
  outputModes: ['Output modes and watermarks', 'https://aicassindra.com/blogs/spark/spark_streaming_watermark.html'],
  foreachBatch: ['foreachBatch guarantees', 'https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html'],
  http5xx: ['5xx server errors explained', 'https://growcreate.co.uk/blog/500-status-codes-a-comprehensive-guide-to-server-side-errors/'],
  http5xxCodes: ['HTTP 500–504 explained', 'https://squarecloud.app/en/learning/websites/http-500-502-503-504-errors'],
  fluentTail: ['Fluent Bit tail input', 'https://docs.fluentbit.io/manual/data-pipeline/inputs/tail'],
  fluentKafka: ['Fluent Bit Kafka output', 'https://docs.fluentbit.io/manual/data-pipeline/outputs/kafka'],
  connectorVersions: ['Kafka to Spark integration', 'https://markaicode.com/integrate/kafka-with-apache-spark/'],
}
function Code({children}) { return <pre><code>{children}</code></pre> }
const SlideContext = createContext(null)
function SectionLabel({section,tone}) { return <p className={`section-label ${tone}`}>{section}</p> }
const NotesSlot = createContext(null)
function Note({children}) { const slot=useContext(NotesSlot);return slot&&createPortal(<p className="note">{children}</p>,slot) }
function Node({label, children, tone = ''}) { return <div className={`node ${tone}`}><strong>{label}</strong>{children && <div>{children}</div>}</div> }
function FlipCard({question,children}) {
 const {title,section,tone}=useContext(SlideContext)
 const [flipped,setFlipped]=useState(false)
 const flip=()=>setFlipped(f=>!f)
 return <div className="flashcard" role="button" tabIndex={0} aria-pressed={flipped} onClick={flip} onKeyDown={e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();flip()}}}><div className="flashcard-inner"><div className="flashcard-face front" aria-hidden={flipped}><SectionLabel section={section} tone={tone}/><p className="flashcard-question">{question}</p><small>Click to flip</small></div><div className="flashcard-face back" aria-hidden={!flipped}><SectionLabel section={section} tone={tone}/><div className="flashcard-title" aria-hidden="true">{title}</div>{children}</div></div></div>
}
// A comparison table: first column names the aspect, each further column one option
function Table({head,rows,className=''}) {
 return <table className={`data-table ${className}`}><thead><tr>{head.map((h,i)=><th key={i} scope="col">{h}</th>)}</tr></thead><tbody>{rows.map(([aspect,...cells])=><tr key={aspect}><th scope="row">{aspect}</th>{cells.map((c,i)=><td key={i}>{c}</td>)}</tr>)}</tbody></table>
}
function Chain({nodes}) {
 return <div className="pipeline chain">{nodes.map(([label,detail,tone],i)=><React.Fragment key={label}>{i>0&&<span className="connector">→</span>}<Node label={label} tone={tone}>{detail}</Node></React.Fragment>)}</div>
}

// ---------- Cover and section heroes ----------
function Opening() {
 return <div className="cover-layout"><h1>From Raw Data to Value</h1><p className="lead">The yitech Big Data pipeline: how one raw log line becomes a dashboard, a report, or an alert.</p></div>
}
function DataIngestionHero() {
 return <div className="cover-layout section-hero"><div><h1>Data & Ingestion</h1><p className="lead">What data looks like, where it comes from, and how it gets collected.</p></div><img className="section-illustration hero-art" src={heroIngest} alt="Two suited cartoon characters, one writing on a clipboard, the other cheering with a raised fist"/></div>
}
function KafkaStorageHero() {
 return <div className="cover-layout section-hero"><div><h1>Kafka & Storage</h1><p className="lead">Buffer the stream, then keep raw and refined data cheaply and durably.</p></div><img className="section-illustration hero-art" src={heroKafka} alt="Two suited cartoon characters at an office desk, one typing on a laptop, the other reading a paper with a coffee cup"/></div>
}
function ProcessingHero() {
 return <div className="cover-layout section-hero"><div><h1>Processing & Consumption</h1><p className="lead">Turn raw events into trustworthy numbers, then put them in front of people and systems.</p></div><img className="section-illustration hero-art" src={heroProcess} alt="Two suited cartoon characters working together at a desk, one at a laptop, the other holding a paper and a coffee"/></div>
}
function DemoHero() {
 return <div className="cover-layout section-hero"><div><h1>End-to-End Demo</h1><p className="lead">Detecting spikes of HTTP 5xx errors, from a Python generator to an alert.</p></div><img className="section-illustration hero-art" src={heroDemo} alt="Two suited cartoon characters walking side by side, one carrying a briefcase, the other a paper bag"/></div>
}

// ---------- Part 1–2: Data & Ingestion ----------
function Storyline() {
 return <><p className="lead">Every keyword in this seminar is a component or a concept inside one link of this chain.</p><Chain nodes={[['Sources','DBs, apps, websites, IoT, logs, files'],['Ingestion','HTTP API, CDC, Fluent Bit'],['Kafka','Buffer and distribute','teal'],['Storage','Data lake on HDFS or S3'],['Processing','Apache Spark','model'],['Consumption','BI, analytics, alerts, AI','output']]}/><p className="takeaway">Data is produced, collected, buffered and distributed, stored, processed, and consumed.</p><p>Our running question: <strong>how fast do we notice when our API starts failing?</strong> The demo at the end answers it with this exact chain.</p><Note>Two current facts to state correctly: Kafka 4.x no longer uses ZooKeeper (KRaft only, since Kafka 4.0 in March 2025), and Spark is on the 4.x line (ANSI SQL on by default, VARIANT type, Spark Connect).</Note></>
}
const rawLine = `{
  "ts": "2026-11-23T10:00:01Z",
  "method": "GET",
  "path": "/api/orders",
  "status": 503,
  "latency_ms": 1200
}`
function RawData() {
 return <><p className="lead">Data exactly as the source produced it, before any cleaning, validation, or reshaping.</p><div className="columns"><div><h2>One raw JSON access-log line</h2><Code>{rawLine}</Code><div className="tool-tags"><span>Unparsed log line</span><span>Sensor reading</span><span>Database row as captured</span></div></div><div><h2>Captured as-is</h2><div className="mini-flow"><span>Sources emit continuously or periodically</span><b>↓ pipeline captures it unchanged</b><span>Lands in a “raw” zone: nothing is lost</span></div><p>Raw data is the <strong>single source of truth</strong>. When business logic changes or a bug is found, you can re-run processing from it.</p></div></div><Note>In the medallion pattern, the bronze (raw) layer retains the original input, so downstream tables can be rebuilt without going back to the source system.</Note></>
}
function DataTypes() {
 return <><div className="toolboxes three"><section><h2>Structured</h2><p>Fixed schema: rows and columns with defined types.</p><div className="tool-tags"><span>Relational tables</span><span>Fixed-column CSV</span></div><p><code>orders(id, customer_id, amount, created_at)</code></p><p className="where">RDBMS, data warehouse, SQL</p></section><section><h2>Semi-structured</h2><p>Self-describing keys or tags; flexible, nested schema.</p><div className="tool-tags"><span>JSON</span><span>XML</span><span>Avro</span><span>key=value logs</span></div><p>JSON API responses, JSON access logs</p><p className="where">Data lake, document DBs</p></section><section><h2>Unstructured</h2><p>No predefined data model.</p><div className="tool-tags"><span>Images</span><span>Video</span><span>Audio</span><span>PDFs</span><span>Free text</span></div><p>Product photos, call recordings, emails</p><p className="where">Object storage (S3), ML/AI pipelines</p></section></div><p className="takeaway">The type decides where data lives and how it is processed. Warehouses favour structured data; lakes accept all three.</p><Note>Spark 4.0 added a VARIANT type specifically for semi-structured data. Variety, one of the V’s on the next slide, is largely about handling all three at once.</Note></>
}
function FiveVs() {
 return <><p className="lead">“Big” starts where one machine’s storage, memory, or throughput can no longer keep up.</p><div className="columns scale"><p><strong>Small data</strong> fits on one machine (MB–GB): Excel, pandas, a single PostgreSQL.</p><p><strong>Big data</strong> is TB–PB or high-rate streams: Kafka, Spark, HDFS or object storage.</p></div><Table head={['V','Meaning','Pipeline implication','Example']} rows={[['Volume','Amount of data','Distributed storage (HDFS/S3), partitioning','Billions of log lines per day'],['Velocity','Speed of generation and processing','Streaming ingestion (Kafka), Structured Streaming','Thousands of HTTP requests per second'],['Variety','Diversity of formats and sources','Schema handling, serialization formats, lake storage','DB tables + JSON logs + images'],['Veracity','Trustworthiness, accuracy, consistency','Cleaning, validation, deduplication (silver layer)','Missing status codes, clock skew, duplicates'],['Value','Business usefulness extracted','Aggregation, BI, ML, alerting (gold layer)','Detecting an outage minutes earlier']]}/><Note>Present the 5 V’s as a teaching framework, not a formal standard. Only Volume, Velocity and Variety come from Doug Laney’s 2001 META Group paper; Veracity and Value were added later by others, and lists vary by author. Laney himself has said veracity is “not [a] measure of bigness,” though it matters for most data.</Note></>
}
function PushPull() {
 return <><div className="columns"><section className="comparison"><h2>Push: the sender initiates</h2><p>Webhooks; Fluent Bit sending to Kafka; producers writing to Kafka.</p><p><strong>+</strong> Low latency; the sender controls timing.</p><p><strong>−</strong> The receiver can be overwhelmed.</p></section><section className="comparison"><h2>Pull: the receiver initiates</h2><p>Kafka consumers fetching from brokers; a batch job querying a DB API; Prometheus scraping.</p><p><strong>+</strong> The receiver controls the pace (natural backpressure); easy replay.</p><p><strong>−</strong> Polling overhead; latency depends on the poll interval.</p></section></div><div className="pipeline"><Node label="Producer">Fluent Bit, apps</Node><span className="connector">push →</span><Node label="Kafka broker" tone="teal">Stores the events</Node><span className="connector">← pull</span><Node label="Consumer" tone="model">Spark job</Node></div><p className="takeaway">Kafka uses both, so a slow consumer never slows producers: they “never need to wait for consumers.”</p><Note>Source vs destination: the same system can be both. In the demo, Kafka is a destination (sink) for Fluent Bit and a source for Spark. Sources care about minimal impact on the producing system; destinations about format, schema, partitioning, and idempotent writes.</Note></>
}
function BatchStreamIngestion() {
 return <><Table className="pair" head={['','Batch ingestion','Streaming ingestion']} rows={[['Unit','Large chunks on a schedule (hourly, daily)','Continuous: event by event, or micro-batch'],['Latency','Minutes to hours','Milliseconds to seconds'],['Tools','Scheduled SQL exports, file drops, Airflow + Spark batch','Kafka, Fluent Bit, Debezium, Spark Structured Streaming'],['Best for','Reports, historical loads, cost efficiency','Monitoring, alerting, fraud detection, real-time personalisation'],['Example',<>Nightly copy of the <code>orders</code> table</>,'Every HTTP request log sent within a second']]}/><p className="takeaway">Our 5xx alert needs streaming: a nightly batch would notice the outage the next morning.</p></>
}
const kafkaEvent = `key:        "order-api"
value:      {"status":503,"path":"/api/orders",…}
timestamp:  2026-11-23T10:00:01Z
headers:    optional metadata`
function EventMessageRecord() {
 return <FlipCard question="Event, message, record: are they three different things?"><p className="lead">In Kafka discussions the words are largely interchangeable. Conceptually, they are three views of one fact.</p><div className="toolboxes three"><section><h2>Event = meaning</h2><p>A fact that “something happened”: a click, a request that returned 503.</p></section><section><h2>Message = transport</h2><p>The event wrapped for a messaging system: payload plus headers or metadata.</p></section><section><h2>Record = storage</h2><p>The serialized unit stored in a log, file, or table.</p></section></div><h2>A Kafka event has a key, value, timestamp, and optional headers</h2><Code>{kafkaEvent}</Code><Note>The Kafka documentation: an event “records the fact that ‘something happened’ in the world or in your business. It is also called record or message in the documentation.” The key and value shown are illustrative.</Note></FlipCard>
}
function Serialization() {
 return <><p className="lead">Serialization turns in-memory objects into bytes for transport and storage; deserialization reverses it.</p><Table head={['','JSON','Avro','Protobuf']} rows={[['Encoding','Text','Binary','Binary'],['Schema','None required (optionally JSON Schema)','Required, defined in JSON',<>Required: <code>.proto</code> IDL + code generation</>],['Human-readable','Yes','No','No'],['Size / speed','Largest, slowest','Compact, fast','Compact, very fast'],['Schema evolution','No enforcement','Strong: reader/writer resolution, defaults, aliases',<>Strong: stable field numbers, <code>reserved</code></>],['Typical use','Web APIs, logs, prototyping, demos','Kafka + Schema Registry, lake ingestion','gRPC, microservices, polyglot systems']]}/><p className="takeaway">JSON in the demo, readable on screen. Production Kafka pipelines usually move to Avro or Protobuf with a Schema Registry.</p><Note>A Schema Registry enforces compatibility and cuts message size. Avro readers resolve differences between the writer’s schema and the reader’s schema, which enables schema evolution. Protobuf identifies fields by number, and “Field numbers should never be reused.”</Note></>
}
const cdcEvent = `{ "op": "u",
  "before": { "id": 123, "status": "pending" },
  "after":  { "id": 123, "status": "paid" },
  "source": { … } }`
function CollectionMethods() {
 return <><div className="toolboxes"><section><h2>HTTP API</h2><p>The source exposes (pull) or the collector exposes (push) a REST endpoint. Best for SaaS data, low-to-medium volume.</p><p>A nightly job calls a CRM’s <code>/contacts?updated_since=…</code></p></section><section><h2>File-based collection</h2><p>Files land on SFTP, S3, or a shared folder, or an agent tails a growing log file.</p><p>Fluent Bit tailing <code>/var/log/app/access.log</code></p></section><section><h2>CDC: change data capture</h2><p>Reads the database’s <strong>transaction log</strong> instead of querying tables. Debezium (on Kafka Connect) streams each change to Kafka.</p><Code>{cdcEvent}</Code></section><section><h2>Message broker</h2><p>Kafka, RabbitMQ, Pulsar: decouple producers from consumers; many consumers subscribe independently.</p><p>Kafka is the de facto choice for high-throughput ingestion because it also <strong>stores and replays</strong> the stream.</p></section></div><Note>Debezium reads the WAL in PostgreSQL, the binlog in MySQL, and redo logs via LogMiner in Oracle. Each change event carries an operation code (c create, u update, d delete, r snapshot read) plus before/after state and source metadata; the row values above are illustrative. CDC benefits: low latency, captures deletes, no polling load on tables.</Note></>
}

// ---------- Part 3–4: Kafka & Storage ----------
function WhyKafka() {
 return <FlipCard question="Why not connect every source straight to every destination?"><div className="columns"><section className="comparison"><h2>Without a broker</h2><p>Every source connects to every destination: <strong>N × M point-to-point integrations</strong>.</p><p>A slow or failed consumer can block the sender or lose data.</p></section><section className="comparison"><h2>With Kafka in the middle</h2><p><strong>Decoupling:</strong> producers and consumers are “fully decoupled and agnostic of each other.”</p><p><strong>Replay:</strong> “events are not deleted after consumption.”</p><p><strong>Fan-out:</strong> one topic feeds Spark, a lake loader, and alerting at once.</p><p><strong>Scale and fault tolerance:</strong> partitioning plus replication.</p></section></div><p className="takeaway">Kafka is a durable, scalable buffer: publish and subscribe, store, and process streams of events.</p></FlipCard>
}
// [partition, broker, events written, next offset for spark-5xx-detector, next offset for lake-archiver]
const partitions=[['P0','broker 1',7,6,3],['P1','broker 2',6,5,2],['P2','broker 3',8,7,4]]
function KafkaArchitecture() {
 return <><div className="kafka-map"><div className="kafka-col"><h2>Producers <span>push</span></h2><Node label="Fluent Bit">Access logs</Node><Node label="Debezium">DB changes</Node><Node label="Applications">Business events</Node></div><span className="connector">→</span><section className="topic"><h2>Topic <code>http-access-logs</code> <span>3 partitions</span></h2>{partitions.map(([p,broker,n,a,b])=><div className="partition" key={p}><span className="partition-label"><strong>{p}</strong>{broker}</span><ol>{Array.from({length:n},(_,i)=><li key={i} className={i===a?'next-a':i===b?'next-b':''}>{i}</li>)}<li className="append" aria-label="new events append here">→</li></ol></div>)}<p className="kafka-legend"><span className="next-a">n</span> next offset for spark-5xx-detector <span className="next-b">n</span> next offset for lake-archiver</p></section><span className="connector">→</span><div className="kafka-col"><h2>Consumer groups <span>pull</span></h2><Node label="spark-5xx-detector" tone="model">Reads the full topic</Node><Node label="lake-archiver" tone="teal">Same events, its own offsets</Node></div></div><p className="takeaway">Each partition is an ordered, append-only log and the unit of parallelism. Within a group, each partition goes to one consumer.</p><p>Since Kafka 4.0, <strong>no ZooKeeper</strong>: a Raft quorum of controller nodes keeps cluster metadata (KRaft mode).</p><Note>The 4.0 upgrade notes: “Apache Kafka 4.0 only supports KRaft mode - ZooKeeper mode has been removed.” Metadata lives in an internal replicated log, __cluster_metadata. ZooKeeper-based clusters must first migrate to KRaft on the 3.9 bridge release; the 4.x line continues (the Kafka site lists releases through 4.4). 4.0 also gave early access to Queues for Kafka (KIP-932, share groups). The demo uses 1 broker; production uses at least 3. Broker placement here is illustrative.</Note></>
}
function KeyOffsetRetention() {
 return <><div className="toolboxes three"><section><h2>Message key</h2><p>Events with the same key go to the same partition, and are read in exactly the order written.</p><p>Key logs by <code>service</code> to keep each service’s logs ordered.</p><p>No key: events spread across partitions; ordering only per partition.</p></section><section><h2>Offset</h2><p>A sequential ID per event within a partition: 0, 1, 2 …</p><p>Groups commit offsets to the internal <code>__consumer_offsets</code> topic, so they resume after a restart.</p><p>“Partition 2, offset 15,342”</p></section><section><h2>Retention</h2><p>How long or how much Kafka keeps, per topic, whether or not anyone consumed it.</p><p><code>log.retention.hours</code> defaults to <strong>168 (7 days)</strong>; <code>log.retention.bytes</code> to −1 (no limit).</p><p>Kafka deletes whole segments, not single messages.</p></section></div><p className="takeaway">Replication copies each partition to several brokers. A common production setting is a replication factor of 3.</p><Note>Log compaction (cleanup.policy=compact) instead keeps the latest value per key.</Note></>
}
function DeleteOnRead() {
 return <FlipCard question="Does Kafka delete a message once it is read?"><p className="lead">No. Reading only moves a consumer group’s offset. Retention decides when old data goes.</p><div className="columns"><section className="comparison"><h2>What reading does</h2><p>A consumer pulls events and advances <strong>its group’s offset</strong>, committed to <code>__consumer_offsets</code>.</p><p>Another group reads the same events independently, at its own pace.</p><p>Restart a consumer and it resumes from the committed offset.</p></section><section className="comparison"><h2>What removes data</h2><p>The topic’s <strong>retention</strong>: time (default 168 hours, 7 days) or size.</p><p>Kafka deletes <strong>whole log segments</strong>, not individual messages.</p><p>Or <strong>compaction</strong>: keep only the latest value per key.</p></section></div><p className="takeaway">That is what makes replay possible: stop the Spark job, restart it, and it picks up where it left off.</p></FlipCard>
}
function BankingFraud() {
 return <><p className="lead">Every card swipe must be checked for fraud within seconds, and many other systems need the same swipe.</p><Chain nodes={[['Card terminals, app','Swipes and online payments'],['card-transactions','Topic, key = card_id, 3 partitions','teal'],['fraud-detector','Rules per card: amount, velocity, travel','model'],['fraud-alerts','Topic','teal'],['Notifier','“Did you make this purchase?”','output']]}/><h2>The same topic also feeds other consumer groups</h2><div className="tool-tags"><span><code>ledger</code>: spend per card</span><span><code>analytics</code>: dashboards</span><span><code>lake-archiver</code>: raw history</span></div><p className="takeaway">A swipe is published once; each system reads it independently, at its own pace.</p><Note>Card IDs in the demo are synthetic tokens such as card-0007. In many real card systems the approve/decline score is computed synchronously during authorization; an event stream like this one feeds near-real-time checks, customer alerts, and the other systems. That is general industry practice, not from the seminar notes.</Note></>
}
function KafkaFitsBanking() {
 return <><Table head={['Banking need','Kafka property','In the demo']} rows={[['Many systems need the same swipe','Consumer groups read one topic independently',<><code>fraud-detector</code> and <code>ledger</code> both read every event</>],['A card’s events in the order they happened','Same key → same partition; order is kept within a partition',<>Key = <code>card_id</code>; “impossible travel” relies on it</>],['Audits, rebuilding balances, testing a new rule','Retention and replay: reading does not delete',<><code>ledger.py --from-beginning</code> rebuilds the balances</>],['Spikes on sale days and paydays','A durable buffer; consumers pull at their own pace','Stop the detector; it catches up on restart'],['More swipes than one detector can check','Scale a group up to the number of partitions','A second detector takes over some partitions']]}/><p className="takeaway">Kafka decouples the card terminals from every system that reacts to a swipe.</p></>
}
function FraudServiceDown() {
 return <FlipCard question="If the fraud service is down for 5 minutes, are transactions lost?"><p className="lead">No. The swipes wait in Kafka, and the detector catches up from its committed offset.</p><div className="columns"><section className="comparison"><h2>While it is down</h2><p>Terminals keep producing to <code>card-transactions</code>; they never wait for consumers.</p><p>The ledger and other groups keep reading as usual.</p><p>The <code>fraud-detector</code> group’s <strong>lag</strong> grows.</p></section><section className="comparison"><h2>When it comes back</h2><p>It resumes from the offset it last committed and checks the backlog in order.</p><p>Nothing is lost while retention (7 days by default) covers the outage.</p><p>But the alerts arrive <strong>late</strong>.</p></section></div><p className="takeaway">Run several detector instances in one group, so one failure moves its partitions instead of stopping detection.</p></FlipCard>
}
const demoApi='/api/kafka-demo'
const demoActions=[['start','Start demo'],['scenario/burst','Fraud: burst'],['scenario/travel','Fraud: travel'],['scenario/big','Fraud: big amount'],['detector/add','Add detector'],['detector/stop','Stop detector'],['ledger/replay','Replay ledger'],['stop','Stop demo']]
const demoPanels=[['producer','Card terminals · producer.py'],['detector','Fraud detectors'],['notifier','Notifier · fraud-alerts'],['ledger','Ledger · group ledger']]
function demoLineClass(source,text) {
 if(source==='system')return 'sys'
 if(text.startsWith('FRAUD'))return 'fraud'
 if(text.startsWith('SMS/push'))return 'sms'
 if(text.startsWith('***'))return 'assign'
 if(text.startsWith('[')||text.startsWith('---'))return 'sys'
 return /\bok$/.test(text)?'quiet':''
}
function DemoPanel({name,label,lines,children}) {
 const ref=useRef(null)
 useEffect(()=>{const el=ref.current;if(el)el.scrollTop=el.scrollHeight},[lines])
 return <section className={`demo-panel ${name}`}><h2>{label}{children}</h2><pre ref={ref}>{lines.map(([key,source,text])=><div key={key} className={demoLineClass(source,text)}>{source.startsWith('detector-')&&<span className="tag">d{source.slice(9)}</span>}{text}</div>)}</pre></section>
}
function LiveDemo() {
 const [api,setApi]=useState(null), [status,setStatus]=useState({state:'stopped',busy:false,detectors:[]}), [panels,setPanels]=useState({producer:[],detector:[],notifier:[],ledger:[]}), [parts,setParts]=useState({}), [message,setMessage]=useState('')
 useEffect(()=>{
  let source, key=0, closed=false
  fetch(`${demoApi}/status`).then(r=>r.json()).then(()=>{
   if(closed)return
   setApi(true)
   source=new EventSource(`${demoApi}/events`)
   source.onmessage=e=>{
    const data=JSON.parse(e.data)
    if(data.status)return setStatus(data.status)
    if(data.reset){setPanels({producer:[],detector:[],notifier:[],ledger:[]});setParts({});return}
    const {source:from,text}=data, panel=from.startsWith('detector')?'detector':from==='system'?'producer':from
    if(from==='system')setMessage(text)
    const assigned=text.match(/^\*\*\* (assigned|revoked) partitions (\[.*\])/)
    if(from.startsWith('detector')&&(assigned||text.startsWith('fraud-detector running')))setParts(p=>({...p,[from]:assigned?.[1]==='assigned'?assigned[2]:assigned?'[]':undefined}))
    if(!panels[panel])return
    key++
    setPanels(p=>({...p,[panel]:[...p[panel].slice(-199),[key,from,text]]}))
   }
  }).catch(()=>!closed&&setApi(false))
  return()=>{closed=true;source?.close()}
 },[])
 function act(e,path) { if(e.detail)e.currentTarget.blur();setStatus(s=>({...s,busy:true}));fetch(`${demoApi}/${path}`,{method:'POST'}).then(r=>r.ok||fetch(`${demoApi}/status`).then(r=>r.json()).then(setStatus)) }
 if(api===false)return <><p className="lead">The live demo runs only from <code>pnpm dev</code> on the presenter’s machine, with Docker Desktop and Python installed.</p><p>To run it by hand, follow the run sheet in <code>lectures/02-big-data-pipeline/demo/kafka-banking/README.md</code>.</p></>
 const {state,busy,detectors}=status, running=state==='running'&&!busy
 const enabled={start:state==='stopped'&&!busy,stop:state!=='stopped'&&!busy,'detector/stop':running&&detectors.length>0}
 return <div className="live-demo">
  <div className="demo-bar"><div className="controls">{demoActions.map(([path,label])=><button key={path} disabled={!api||!(enabled[path]??running)} onClick={e=>act(e,path)}>{label}</button>)}</div><p className="demo-status"><strong className={state}>{busy&&state==='running'?'working':state}</strong> {message}</p></div>
  <div className="demo-panels">{demoPanels.map(([name,label])=><DemoPanel key={name} name={name} label={label} lines={panels[name]}>{name==='detector'&&<span className="parts">{detectors.length?detectors.map(d=><code key={d}>d{d.slice(9)} {parts[d]??'…'}</code>):state==='running'&&<code className="down">no detector running</code>}</span>}</DemoPanel>)}</div>
  <Note>Start demo: Docker check, venv on first run, Kafka up, topics, then one detector, the ledger, the notifier and normal traffic (about 1 swipe per second). Point at the producer’s <code>p1 off 3 card-0007</code>: a card always lands on the same partition. The detector shows <code>d1 [0, 1, 2]</code>: one detector owns all 3 partitions. Fraud buttons: burst = 8 swipes on card-0007 (velocity), travel = card-0011 in VN then BR (impossible travel, works because both events are on one partition, in order), big = 9,850 USD on card-0003. Each one shows a FRAUD line and an SMS in the notifier. Add detector: the partitions split, e.g. d1 [0, 1] and d2 [2]; rule of thumb, at most 3 busy detectors for 3 partitions. Stop detector: it leaves the group cleanly and the other takes [0, 1, 2] back within seconds. Service down: stop every detector, click Fraud: big amount, wait, then Add detector; it resumes from its committed offset and raises the alert late. Replay ledger: restarts it with --from-beginning; the table after 10 s counts every retained event. Stop demo stops everything and runs docker compose down. Kafka UI (Consumers page): localhost:8080.</Note>
 </div>
}
function RealBank() {
 return <><Table className="pair" head={['','In the demo','In a real bank']} rows={[['Data contracts','JSON, no schema','Avro or Protobuf with a schema registry and compatibility checks'],['Delivery','At least once; an alert may repeat','Idempotent producers, transactions for exactly-once processing, deduplicated alerts'],['Security','Plaintext, no authentication','TLS, authentication, ACLs; card data tokenised or encrypted to limit PCI DSS scope'],['Detection','Three hard-coded rules, state in memory','ML risk scores alongside rules; state kept in a fault-tolerant state store'],['Availability','1 broker','3 or more brokers, replication factor 3, replication across data centres']]}/><p className="takeaway">The core idea stays the same: one stream of swipes, many independent consumers.</p><Note>These are general industry practices, not from the seminar notes. Exact requirements depend on the organisation, its regulators, and its PCI DSS assessment.</Note></>
}
function StorageCompare() {
 return <><Table className="storage" head={['','Operational database','Data warehouse','Data lake','Lakehouse']} rows={[['Purpose','Run the application: insert and update single rows','Analyse history across the business','Keep everything in its original format','Warehouse features directly on lake files'],['Data','Current state','Cleaned, structured, historical','Raw, all types','All types, with table semantics'],['Schema','Normalised for consistency','Schema-on-write; star/snowflake','Schema-on-read','Enforced on tables, flexible underneath'],['Typical use','“Insert order #123”','“Revenue by region by month for 3 years”','Data engineers, data scientists','Both analysts and engineers'],['Examples','PostgreSQL, MySQL, Oracle','Redshift, BigQuery, Snowflake, Synapse','S3 / HDFS + files','Delta Lake, Iceberg, Hudi on S3']]}/><p className="takeaway">Lakehouse: an open table format on lake files adds ACID transactions, schema evolution, time travel, updates and deletes.</p><Note>2025–2026: the Apache Iceberg v3 spec adds deletion vectors, a variant type, row lineage, geospatial types and nanosecond timestamps. Delta Lake 4.0 shipped alongside Spark 4.0, and Delta’s UniForm lets one table be read as both Delta and Iceberg. The formats are converging, so the choice is becoming less of a lock-in decision. Risks: a lake without governance becomes a “data swamp”; a warehouse is rigid and costly for raw or unstructured data.</Note></>
}
function LakeVsDatabase() {
 return <FlipCard question="Is a data lake just a big database?"><div className="columns"><section className="comparison"><h2>A database runs the application</h2><p>Many small, fast transactions on the <strong>current state</strong>.</p><p>Structure is defined up front, normalised for consistency.</p><p>PostgreSQL, MySQL, Oracle.</p></section><section className="comparison"><h2>A lake keeps raw files</h2><p>Large volumes in their <strong>original format</strong>, structured to unstructured, on cheap storage (HDFS, S3).</p><p><strong>Schema-on-read:</strong> structure is applied when data is read, not when written.</p><Code>{'s3://yitech-lake/raw/http_logs/date=2026-11-23/'}</Code></section></div><p className="takeaway">A lake stores; an engine such as Spark brings the compute. Without governance, it becomes a “data swamp.”</p></FlipCard>
}
function Medallion() {
 return <><p className="lead">“Incrementally and progressively improve the structure and quality of data as it flows through each layer.”</p><div className="medallion">{[['Bronze','raw','Raw JSON log lines from Kafka','Append-only; only ingestion metadata is added',''],['Silver','cleaned, validated','http_requests(ts, service, path, status, latency_ms)','Parse JSON, cast types, drop malformed rows, dedupe','teal'],['Gold','business-ready','error_rate_per_minute(service, window, total, errors_5xx, rate)','Aggregations, joins, KPIs','gold']].map(([name,kind,example,ops,tone],i)=><React.Fragment key={name}>{i>0&&<span className="connector">→</span>}<section><Node label={`${name} · ${kind}`} tone={tone}><code>{example}</code></Node><p>{ops}</p></section></React.Fragment>)}</div><p className="takeaway">Veracity is earned in silver; value is delivered from gold.</p><Note>Databricks term, also called “multi-hop”: “bronze (raw), silver (validated), and gold (enriched)” layers. Table names are the demo’s examples.</Note></>
}
function KeepRaw() {
 return <FlipCard question="Why keep raw data if we clean it later?"><p className="lead">Because cleaning rules change, and bugs get found. Raw data lets you rebuild.</p><div className="columns"><section className="comparison"><h2>Rebuild without the source</h2><p>Bronze retains the original input, so silver and gold tables can be <strong>rebuilt from it</strong> without going back to the source system.</p><p>New business logic? Re-run processing over history.</p></section><section className="comparison"><h2>Kafka is not the archive</h2><p>Kafka keeps events only for its <strong>retention period</strong> (7 days by default).</p><p>In the demo, a separate consumer group, <code>lake-archiver</code>, lands raw events in a bronze path on cheap object storage.</p></section></div><p className="takeaway">This is the ELT habit: load raw first, transform inside the lake or warehouse.</p></FlipCard>
}
function HdfsObjectStorage() {
 return <><div className="columns"><section className="comparison"><h2>HDFS</h2><p>A <strong>NameNode</strong> holds metadata (namespace, block locations); <strong>DataNodes</strong> store the blocks.</p><p>Files split into large blocks (“a typical block size … is 128 MB”), each commonly replicated 3 times.</p><p>Compute and storage co-located; the NameNode’s metadata limits scaling.</p><p>Today: legacy and on-premise Hadoop.</p></section><section className="comparison"><h2>Object storage: S3, MinIO</h2><p><strong>Objects</strong> (bytes + metadata) in <strong>buckets</strong>, addressed by key over HTTP APIs.</p><p>Practically unlimited scale; storage decoupled from compute.</p><p>The <strong>S3 API</strong> is the de facto standard that Spark, Iceberg, and Delta all speak.</p><p>Today: the default for cloud data lakes and lakehouses.</p></section></div><p className="takeaway">MinIO is a self-hosted, S3-compatible store: fine for the demo, but not a default for new production.</p><Note>MinIO’s open-source Community Edition entered maintenance mode on December 3, 2025 (README commit); on February 12, 2026 the README said “THIS REPOSITORY IS NO LONGER MAINTAINED,” and the repository was archived on April 25, 2026 (some sources say February 13). These dates come from secondary sources. For new production, evaluate Ceph, Garage, SeaweedFS, a cloud S3 service, or a commercial MinIO license.</Note></>
}

// ---------- Part 5–6: Processing & Consumption ----------
function Refine() {
 return <><p className="lead">Raw data is incomplete, inconsistent, duplicated, mixed-format, and too granular for business questions.</p><Chain nodes={[['10 million raw log lines'],['Clean','Drop malformed JSON, dedupe, fix time zones, discard lines missing status'],['Transform','Parse JSON, cast types, conform','teal'],['Aggregate','count(*) and sum(is_5xx) per minute per service','model'],['One chart','5xx error rate per minute per service','output']]}/><Table className="pair" head={['','ETL: transform, then load','ELT: load, then transform']} rows={[['Transformation runs','In a separate engine, before the target','Inside the warehouse or lakehouse (SQL, Spark)'],['Raw data kept?','Often not','Yes: the bronze layer'],['Fits','Traditional warehouses, strict schemas, masking before load','Cloud warehouses, lakes, lakehouses, medallion'],['Tools','Informatica, SSIS, Spark jobs before load','dbt, Spark SQL, BigQuery or Snowflake SQL']]}/></>
}
function BatchStreamProcessing() {
 return <><div className="columns"><section className="comparison"><h2>Batch: bounded data</h2><p>A day’s files. Minutes to hours. Simpler, easy to rerun.</p><Code>{`spark.read …
SELECT status, count(*)
FROM http_requests
GROUP BY status`}</Code><p>Nightly report of yesterday’s error rate.</p></section><section className="comparison"><h2>Stream: unbounded events</h2><p>Continuously arriving. Milliseconds to seconds. State, late data, exactly-once concerns.</p><Code>{`spark.readStream.format("kafka")
  .option("subscribe", "http-access-logs")
  .load()`}</Code><p>Alert within a minute when the 5xx rate spikes.</p></section></div><p className="takeaway">Structured Streaming: write a streaming query like a batch query; Spark runs it incrementally.</p><Note>By default Structured Streaming uses a micro-batch engine, “achieving end-to-end latencies as low as 100 milliseconds and exactly-once fault-tolerance guarantees” via checkpointing and write-ahead logs. Key concepts: event-time windows, watermarks, output modes (append, update, complete), checkpoint location.</Note></>
}
function Spark() {
 return <><p className="lead">A distributed engine for large-scale data processing, with APIs in Python (PySpark), Scala, Java, SQL, and R.</p><div className="pipeline"><Node label="Driver" tone="model">Runs main(), creates the SparkContext, sends tasks</Node><span className="connector">⇄</span><Node label="Cluster manager">Standalone, YARN, or Kubernetes: allocates resources</Node><span className="connector">→</span><Node label="Executors" tone="teal">Processes on cluster nodes: run tasks, store data</Node></div><div className="toolboxes four"><section><h2>RDD</h2><p>Original low-level, immutable, partitioned collection; rebuilt from lineage. Rarely written directly.</p></section><section><h2>DataFrame</h2><p>Distributed table with typed columns, optimised by Catalyst. The recommended API.</p></section><section><h2>Spark SQL</h2><p>SQL directly on DataFrames and tables; the same engine.</p></section><section><h2>Structured Streaming</h2><p>Stream processing built on the Spark SQL engine.</p></section></div><p className="takeaway">Spark 4.x: ANSI SQL on by default, Java 17, VARIANT type, Spark Connect thin client.</p><Note>Spark 4.0 (May 23, 2025): invalid casts and divide-by-zero now raise errors instead of returning NULL; also transformWithState. Spark 4.1 (December 16, 2025) added Spark Declarative Pipelines and a Real-time Mode for Structured Streaming. The Apache Spark News page lists 4.3.0 (October 30, 2026) as latest. Test Spark 3.x demo code. The driver’s web UI (typically port 4040) shows jobs, stages, and executors.</Note></>
}
function Consumption() {
 return <><p className="lead">The pipeline pays off where people and systems use the curated data.</p><div className="toolboxes"><section><h2>BI and dashboards</h2><p>Power BI, Tableau, Looker, Superset, Metabase, or Grafana query the warehouse or lakehouse via SQL.</p><p>Daily active users, revenue, API error rate per service.</p></section><section><h2>Analytics and reporting</h2><p>Descriptive (what happened) and diagnostic (why) questions; recurring reports.</p><p>Weekly: “Top 10 endpoints by 5xx errors and their p95 latency.”</p></section><section className="highlight"><h2>Real-time monitoring and alerting</h2><p>Windowed metrics on the stream → thresholds or baselines → Slack, email, PagerDuty, Telegram, or an alerts topic.</p><p>“Alert if 5xx rate &gt; 5% in any 1-minute window with at least 100 requests.” <strong>Our demo.</strong></p></section><section><h2>Machine learning and AI</h2><p>Lakes supply training data (silver, gold); streams supply real-time features. Increasingly feeds LLM/RAG apps.</p><p>Anomaly detection on months of per-minute error rates, instead of a fixed threshold.</p></section></div></>
}

// ---------- Part 7: End-to-end demo ----------
function Http5xx() {
 return <><p className="lead">A 5xx means the request was valid but the server failed to fulfil it. A spike usually signals an incident on our side.</p><div className="tool-tags status-classes"><span>2xx success</span><span>3xx redirection</span><span>4xx client error</span><span className="hot">5xx server error</span></div><Table head={['Code','Name','Typical cause']} rows={[['500','Internal Server Error','Unhandled exception or bug in the application'],['502','Bad Gateway','Proxy or load balancer got an invalid response from the upstream app'],['503','Service Unavailable','Server overloaded or in maintenance (temporary)'],['504','Gateway Timeout','Proxy waited too long for the upstream app']]}/><p className="metric">5xx error rate = 5xx responses ÷ total requests, per time window</p></>
}
const demoRecord = `{"timestamp":"2026-11-23T10:15:02.123Z",
 "service":"order-api","method":"POST",
 "path":"/api/orders","status":502,
 "latency_ms":3021,"client_ip":"10.0.0.12"}`
// Each step: [stage, role, what the data looks like here, explanation]
const demoSteps = [
 ['Generator', 'Data source', demoRecord, 'A Python script simulates a web server: one JSON access-log line per request, appended to a file, with an injected period of high 5xx.'],
 ['Fluent Bit', 'Ingestion', `tail /var/log/demo/access.log
  parser: json      → one structured record per line
kafka brokers: kafka:9092
  topics: http-access-logs
  message_key_field: service   → key "order-api"`, 'The tail input turns each new line into a record; the Kafka output produces it to the topic, keyed by service.'],
 ['Kafka', 'Buffer & distribution', `topic:     http-access-logs
partition: 2
offset:    15342
key:       "order-api"
value:     {"timestamp":"2026-11-23T10:15:02.123Z", …}`, 'Stored durably for the retention period. The Spark detector and a lake archiver read it in separate consumer groups.'],
 ['Spark', 'Processing', `event_time  2026-11-23 10:15:02.123
service     order-api
status      502   → counts as errors_5xx
window      [10:15, 10:16)  per service
watermark   2 minutes`, 'Structured Streaming parses the value, then counts total requests and 5xx per 1-minute window, with a watermark for late data.'],
 ['Storage', 'Gold table', `s3a://yitech-lake/gold/http_error_rate/
service     order-api
window      [10:15, 10:16)
total       1200
errors_5xx  96
error_rate  0.08`, 'Per-minute aggregates are appended to a gold table, for dashboards, post-mortems, SLA reports, and ML training.'],
 ['Alert', 'Consumption', 'ALERT order-api 2026-11-23 10:15:00: 5xx rate 8.0%', 'error_rate > 5% and total ≥ 100 in a 1-minute window: send a Slack, Telegram, or email webhook, or produce to a Kafka alerts topic.'],
]
function DemoStepper() {
 const [step,setStep]=useState(0)
 const [stage,role,data,text]=demoSteps[step]
 return <><p className="lead">Follow one log line, a 502 from order-api, through every stage. Click a stage or step through.</p><div className="pipeline chain demo-chain">{demoSteps.map(([name,r],i)=><React.Fragment key={name}>{i>0&&<span className="connector">→</span>}<button className={`node${i===2?' teal':i===3?' model':i===5?' output':''}${i===step?' active':''}`} aria-pressed={i===step} onClick={()=>setStep(i)}><strong>{name}</strong><div>{r}</div></button></React.Fragment>)}</div><div className="demo-step" key={step}><div><div className="replay-heading"><strong>{stage}: {role}</strong><span>{step+1} / {demoSteps.length}</span></div><Code>{data}</Code></div><div><p className="demo-text">{text}</p><div className="controls"><button disabled={step===0} onClick={()=>setStep(step-1)}>← Previous stage</button><button disabled={step===demoSteps.length-1} onClick={()=>setStep(step+1)}>Next stage →</button></div></div></div><Note>The record, topic, key, partition/offset example, paths, and threshold come from the seminar notes. The gold-row counts and the alert percentage are illustrative numbers. Demo talking point: stop the Spark job for a minute, restart it, and show that it resumes from its checkpointed offsets with no data loss.</Note></>
}
const generatorCode = `while True:
    spike = 60 <= int(time.time()) % 300 < 120
    # 1 minute of trouble every 5 minutes
    status = random.choice([500, 502, 503, 504]) \\
        if spike and random.random() < 0.3 \\
        else random.choice([200]*90 + [404]*5 + [500])
    rec = {"timestamp": …, "service": "order-api",
           "method": "GET", "path": "/api/orders",
           "status": status,
           "latency_ms": random.randint(5, 800)}
    with open("/var/log/demo/access.log", "a") as f:
        f.write(json.dumps(rec) + "\\n")
    time.sleep(0.01)`
const fluentBitConfig = `pipeline:
  inputs:
    - name: tail
      path: /var/log/demo/access.log
      parser: json
      db: /var/lib/fluent-bit/tail.db
      tag: http.access
  outputs:
    - name: kafka
      match: 'http.*'
      brokers: kafka:9092
      topics: http-access-logs
      format: json
      message_key_field: service`
function DemoIngestion() {
 return <><div className="columns"><div><h2>1. Python mock generator <span className="tag">abbreviated</span></h2><Code>{generatorCode}</Code></div><div><h2>2. Fluent Bit: tail the file, produce to Kafka</h2><Code>{fluentBitConfig}</Code></div></div><p className="takeaway">The app only writes a local file. Shipping, buffering, and retries are Fluent Bit’s job.</p><Note>The tail input works “like tail -f”: each new line becomes a record; parser: json handles JSON Lines. The db option remembers file offsets so Fluent Bit resumes correctly after a restart. The Kafka Producer output is built on librdkafka; message_key_field sets the Kafka message key from a record field. Code is an illustrative sketch.</Note></>
}
const sparkCode = `raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "http-access-logs").load())

logs = (raw.select(F.from_json(F.col("value").cast("string"),
                               schema).alias("r"))
           .select("r.*")
           .withColumnRenamed("timestamp", "event_time")
           .where(F.col("status").isNotNull()))   # cleaning

agg = (logs.withWatermark("event_time", "2 minutes")
   .groupBy(F.window("event_time", "1 minute"), "service")
   .agg(F.count("*").alias("total"),
        F.sum(F.when(F.col("status").between(500, 599), 1)
               .otherwise(0)).alias("errors_5xx"))
   .withColumn("error_rate", F.col("errors_5xx") / F.col("total")))

def handle_batch(df, batch_id):
    df.write.mode("append").parquet("s3a://yitech-lake/gold/http_error_rate/")
    for row in df.where("total >= 100 AND error_rate > 0.05").collect():
        print(f"ALERT {row.service} {row.window.start}: …")

(agg.writeStream.outputMode("update").foreachBatch(handle_batch)
    .option("checkpointLocation", "s3a://yitech-lake/_checkpoints/http_5xx")
    .trigger(processingTime="10 seconds").start())`
function DemoSpark() {
 return <div className="code-explain"><Code>{sparkCode}</Code><div><section><h2>Read Kafka</h2><p>Rows have <code>key</code>, <code>value</code> (binary), <code>topic</code>, <code>partition</code>, <code>offset</code>, <code>timestamp</code>. Cast <code>value</code> to string, parse with a schema.</p></section><section><h2>Watermark: 2 minutes</h2><p>“Late data within the threshold will be aggregated, but data later than the threshold will start getting dropped.” Old window state can be discarded.</p></section><section><h2>Update or append?</h2><p><strong>update</strong> emits revised counts every trigger: fast, but may alert twice per window. <strong>append</strong> emits each window once, after the watermark passes: fewer duplicates, later.</p></section><section><h2>Restart safely</h2><p>With a checkpoint, a restarted query resumes where it left off.</p></section></div><Note>Abbreviated from the seminar sketch (imports, SparkSession, and schema omitted). foreachBatch sinks give at-least-once delivery unless writes are idempotent; deduplicate alerts in the alert sink. For streaming queries, startingOffsets defaults to "latest". The Spark Kafka connector package must match the Spark and Scala versions.</Note></div>
}
function Architecture() {
 return <><Chain nodes={[['Data sources','DBs, apps, websites, IoT, logs, files'],['Ingestion','API, CDC, Fluent Bit, Kafka','teal'],['Storage','Data lake: HDFS or S3, bronze and silver'],['Processing','Spark: clean, transform, aggregate','model'],['Warehouse','Curated, modelled data for fast SQL'],['Consumption','BI, analytics, ML/AI, APIs, alerts','output']]}/><div className="verbs"><p><strong>Ingestion decouples</strong>: Kafka absorbs bursts and allows replay.</p><p><strong>The lake preserves</strong> raw data, so processing can be rerun.</p><p><strong>Spark refines</strong> data in layers, batch and streaming.</p><p><strong>The warehouse serves</strong> curated data quickly.</p><p><strong>Consumers extract value.</strong></p></div><p className="takeaway">Streaming paths can skip from Spark straight to consumption, as the demo’s alert does. In a lakehouse, the “warehouse” is often gold tables on the same object storage.</p></>
}
function Production() {
 return <><Table className="pair" head={['','In the demo','In production']} rows={[['Serialization','JSON, readable on screen','Avro or Protobuf with a Schema Registry'],['Kafka','1 broker','Multiple brokers, replication factor 3'],['Storage','Plain Parquet on MinIO','A lakehouse table format (Delta, Iceberg); MinIO CE is in maintenance mode'],['Alerts','update mode may alert twice per window','Deduplicate alerts in the sink'],['Versions','Whatever is installed','Test against the exact Spark, Kafka, and Fluent Bit versions']]}/><h2>Show, don’t tell</h2><div className="tool-tags"><span>Open the Spark UI on port 4040</span><span>List Kafka consumer-group offsets</span><span>Pause and restart Spark to show replay</span></div><Note>Re-check release pages before the seminar: Kafka 4.4 and Spark 4.3.0 are reported as the latest lines as of late 2026. Code snippets are illustrative sketches, not production code. Structured Streaming’s exactly-once guarantee requires replayable sources and idempotent or transactional sinks.</Note></>
}
function Ending() {
 return <><p className="lead">Where would this pipeline help your team notice problems sooner?</p><div className="course-sections"><section><h2>Collect without coupling</h2><p>Agents and Kafka decouple sources from processing, absorb bursts, and allow replay.</p></section><section><h2>Keep the raw data</h2><p>The lake preserves bronze data, so processing can always be rerun.</p></section><section><h2>Refine toward value</h2><p>Spark cleans and aggregates; dashboards and alerts put the result to use.</p></section></div></>
}

const slides = [
 { title: 'From Raw Data to Value', component: Opening, hero: true, refs: [] },
 { title: 'Data & Ingestion', component: DataIngestionHero, hero: true, refs: [] },
 { title: 'One pipeline, one storyline', section: 'Data & Ingestion', tone: 'technique', component: Storyline, refs: ['kafkaUpgrade', 'spark4Changes'] },
 { title: 'Raw data: the single source of truth', section: 'Data & Ingestion', tone: 'technique', component: RawData, refs: ['medallionAnswers'] },
 { title: 'Structured, semi-structured, unstructured', section: 'Data & Ingestion', tone: 'technique', component: DataTypes, refs: ['spark40'] },
 { title: 'When data becomes big: the 5 V’s', section: 'Data & Ingestion', tone: 'technique', component: FiveVs, refs: ['bigDataDef', 'laney', 'fiveVs'] },
 { title: 'Push or pull?', section: 'Data & Ingestion', tone: 'technique', component: PushPull, refs: ['kafkaIntro'] },
 { title: 'Batch or streaming ingestion?', section: 'Data & Ingestion', tone: 'technique', component: BatchStreamIngestion, refs: [] },
 { title: 'Event, message, record', section: 'Data & Ingestion', tone: 'technique', component: EventMessageRecord, refs: ['kafkaIntro'] },
 { title: 'JSON, Avro, or Protobuf?', section: 'Data & Ingestion', tone: 'technique', component: Serialization, refs: ['avro', 'protobuf', 'serialization'] },
 { title: 'Four ways to collect data', section: 'Data & Ingestion', tone: 'technique', component: CollectionMethods, refs: ['cdc'] },
 { title: 'Kafka & Storage', component: KafkaStorageHero, hero: true, refs: [] },
 { title: 'Why Kafka?', section: 'Kafka & Storage', tone: 'technique', component: WhyKafka, refs: ['kafkaIntro'] },
 { title: 'Inside Kafka: producers, partitions, consumer groups', section: 'Kafka & Storage', tone: 'technique', component: KafkaArchitecture, refs: ['kafkaIntro', 'kafkaUpgrade', 'kraft'] },
 { title: 'Key, offset, retention', section: 'Kafka & Storage', tone: 'technique', component: KeyOffsetRetention, refs: ['kafkaIntro', 'offsets', 'kafkaRetention'] },
 { title: 'Reading does not delete', section: 'Kafka & Storage', tone: 'technique', component: DeleteOnRead, refs: ['kafkaIntro', 'retentionPolicy'] },
 { title: 'Kafka in banking: card fraud detection', section: 'Kafka & Storage', tone: 'practice', component: BankingFraud, refs: [] },
 { title: 'Why Kafka fits card payments', section: 'Kafka & Storage', tone: 'technique', component: KafkaFitsBanking, refs: ['kafkaIntro'] },
 { title: 'The fraud service is down', section: 'Kafka & Storage', tone: 'practice', component: FraudServiceDown, refs: ['kafkaIntro', 'kafkaRetention'] },
 { title: 'Live demo', section: 'Kafka & Storage', tone: 'practice', component: LiveDemo, refs: [] },
 { title: 'What a real bank adds', section: 'Kafka & Storage', tone: 'technique', component: RealBank, refs: [] },
 { title: 'Database, warehouse, lake, lakehouse', section: 'Kafka & Storage', tone: 'technique', component: StorageCompare, refs: ['lakeVsWarehouse', 'lakehouse', 'convergence'] },
 { title: 'A lake is not a big database', section: 'Kafka & Storage', tone: 'technique', component: LakeVsDatabase, refs: ['lakeVsWarehouse', 'schemaOnRead'] },
 { title: 'Bronze, silver, gold', section: 'Kafka & Storage', tone: 'technique', component: Medallion, refs: ['medallion'] },
 { title: 'Keep the raw data', section: 'Kafka & Storage', tone: 'practice', component: KeepRaw, refs: ['medallionAnswers', 'kafkaRetention'] },
 { title: 'HDFS or object storage?', section: 'Kafka & Storage', tone: 'technique', component: HdfsObjectStorage, refs: ['hdfs', 'minio'] },
 { title: 'Processing & Consumption', component: ProcessingHero, hero: true, refs: [] },
 { title: 'From raw to query-ready: ETL or ELT', section: 'Processing & Consumption', tone: 'technique', component: Refine, refs: [] },
 { title: 'Batch or stream processing?', section: 'Processing & Consumption', tone: 'technique', component: BatchStreamProcessing, refs: ['streamingGuide'] },
 { title: 'Apache Spark in one slide', section: 'Processing & Consumption', tone: 'technique', component: Spark, refs: ['sparkCluster', 'spark40', 'sparkNew'] },
 { title: 'Where the value shows up', section: 'Processing & Consumption', tone: 'practice', component: Consumption, refs: [] },
 { title: 'End-to-End Demo', component: DemoHero, hero: true, refs: [] },
 { title: 'What we detect: HTTP 5xx spikes', section: 'End-to-End Demo', tone: 'practice', component: Http5xx, refs: ['http5xx', 'http5xxCodes'] },
 { title: 'Follow one log line', section: 'End-to-End Demo', tone: 'practice', component: DemoStepper, refs: [] },
 { title: 'Generate and ship the logs', section: 'End-to-End Demo', tone: 'practice', component: DemoIngestion, refs: ['fluentTail', 'fluentKafka'] },
 { title: 'Spark: 5xx rate per minute, with a watermark', section: 'End-to-End Demo', tone: 'practice', component: DemoSpark, refs: ['sparkKafka', 'watermark', 'outputModes', 'foreachBatch'] },
 { title: 'The overall architecture', section: 'End-to-End Demo', tone: 'technique', component: Architecture, refs: [] },
 { title: 'What production would change', section: 'End-to-End Demo', tone: 'practice', component: Production, refs: ['serialization', 'minio', 'connectorVersions'] },
 { title: 'Questions?', component: Ending, refs: [] },
]
const flipSlides = new Set([EventMessageRecord,WhyKafka,DeleteOnRead,FraudServiceDown,LakeVsDatabase,KeepRaw])
function currentSlide() { const n=Number(location.hash.slice(1));return Number.isInteger(n)&&n>=1&&n<=slides.length?n-1:0 }
function App() {
 const [index,setIndex]=useState(currentSlide), [notes,setNotes]=useState(false), [slot,setSlot]=useState(null)
 function go(next) { location.hash=String(Math.max(0,Math.min(slides.length-1,next))+1) }
 useEffect(()=>{const sync=()=>setIndex(currentSlide());const key=e=>{if(e.target.closest('button,select,input,a,textarea,[data-slide-scroll]')||e.altKey||e.ctrlKey||e.metaKey)return;if(e.key==='ArrowRight'||e.key==='PageDown'){e.preventDefault();go(currentSlide()+1)}if(e.key==='ArrowLeft'||e.key==='PageUp'){e.preventDefault();go(currentSlide()-1)}if(e.key==='n'||e.key==='N')setNotes(n=>!n)};window.addEventListener('hashchange',sync);window.addEventListener('keydown',key);return()=>{window.removeEventListener('hashchange',sync);window.removeEventListener('keydown',key)}},[])
 const slide=slides[index], Content=slide.component, cover=slide.hero===true
 useEffect(()=>{document.documentElement.classList.toggle('cover-page',cover);return()=>document.documentElement.classList.remove('cover-page')},[cover])
 return <div className={cover?'stage stage-cover':'stage'}><main className={cover?'slide slide-cover':flipSlides.has(Content)?'slide slide-flip':'slide'} key={index}>{!cover&&<header className={flipSlides.has(Content)?'sr-only':'slide-heading'}>{slide.section&&<SectionLabel section={slide.section} tone={slide.tone}/>}<h1>{slide.title}</h1></header>}<div className="slide-body" role="region" tabIndex={0} aria-label="Slide content"><SlideContext.Provider value={slide}><NotesSlot.Provider value={notes?slot:null}><Content/></NotesSlot.Provider></SlideContext.Provider></div></main><div className="notes" ref={setSlot}/><footer className="chrome"><a href="../../">From Raw Data to Value</a><button aria-pressed={notes} onClick={()=>setNotes(!notes)}>Notes</button>{slide.refs.length>0&&<span className="sources">Sources: {slide.refs.map(key=><a key={key} href={sources[key][1]} target="_blank" rel="noreferrer">{sources[key][0]}</a>)}</span>}<label className="counter"><span aria-hidden="true">{index+1} / {slides.length}</span><select aria-label={`Slide ${index+1} of ${slides.length}. Choose a slide`} value={index} onChange={e=>go(Number(e.target.value))}>{slides.map(({title,section},i)=><option key={title} value={i}>{i+1}. {section?section+' — ':''}{title}</option>)}</select></label></footer><div className="progress" aria-hidden="true"><span style={{width:`${(index+1)/slides.length*100}%`}}/></div></div>
}
createRoot(document.getElementById('root')).render(<App/> )
