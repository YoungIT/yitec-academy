import React, { createContext, useContext, useEffect, useState } from 'react'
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
  s3aCommitters: ['S3A committers', 'https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/committers.html'],
  s3Consistency: ['Amazon S3 strong consistency', 'https://aws.amazon.com/s3/consistency/'],
  sparkCluster: ['Spark cluster mode overview', 'https://spark.apache.org/docs/latest/cluster-overview.html'],
  sparkNew: ['What’s new in Spark 4.x', 'https://answers.databricks.com/new-apache-spark'],
  streamingGuide: ['Structured Streaming guide (3.5.6)', 'https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html'],
  sparkKafka: ['Spark 3.5.6 + Kafka integration', 'https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html'],
  fpGrowth: ['FP-Growth in Spark MLlib (3.5.6)', 'https://spark.apache.org/docs/3.5.6/ml-frequent-pattern-mining.html'],
  connectorVersions: ['Kafka to Spark integration', 'https://markaicode.com/integrate/kafka-with-apache-spark/'],
  mapreduceTutorial: ['Hadoop MapReduce tutorial', 'https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html'],
  rddPaper: ['Resilient Distributed Datasets (NSDI 2012)', 'https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia'],
  sparkOverview: ['Apache Spark overview', 'https://spark.apache.org/docs/latest/'],
}
// Light syntax tint: odd split() parts are strings, comments, standalone numbers, or line-leading `key:`
const tokens=/("(?:[^"\\\n]|\\.)*"|'[^'\n]*'|#.*|^[ \t-]*[A-Za-z_][\w.]*(?=:)|(?<![\w.-]|\d:)\d+(?:\.\d+)?(?![\w:-]))/gm
const tokenClass=(t,next)=>t[0]==='#'?'tok-comment':/^["']/.test(t)?(/^\s*:/.test(next)?'tok-key':'tok-string'):/\d/.test(t[0])?'tok-number':'tok-key'
function Code({children}) { const parts=typeof children==='string'?children.split(tokens):[children];return <pre><code>{parts.map((t,i)=>i%2?<span key={i} className={tokenClass(t,parts[i+1])}>{t}</span>:t)}</code></pre> }
const SlideContext = createContext(null)
function SectionLabel({section,tone}) { return <p className={`section-label ${tone}`}>{section}</p> }
const NotesSlot = createContext(null)
function Note({children}) { const slot=useContext(NotesSlot);return slot&&createPortal(<p className="note">{children}</p>,slot) }
// Hand-drawn 24×24 stroke icons (decorative), keyed by the stage label they sit on
const db='M5 5c0-1.7 3.1-3 7-3s7 1.3 7 3-3.1 3-7 3-7-1.3-7-3zM5 5v14c0 1.7 3.1 3 7 3s7-1.3 7-3V5M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3', inbox='M12 3v11M7 9l5 5 5-5M4 15v4a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-4', log='M3 4h18v4H3zM3 10h18v4H3zM3 16h18v4H3zM9 4v4M15 10v4M11 16v4', lake='M3 8c2-2 4-2 6 0s4 2 6 0 4-2 6 0M3 13c2-2 4-2 6 0s4 2 6 0 4-2 6 0M3 18c2-2 4-2 6 0s4 2 6 0 4-2 6 0', spark='M12 2l2.4 7.6L22 12l-7.6 2.4L12 22l-2.4-7.6L2 12l7.6-2.4z', bars='M3 21h18M6 18v-6M11 18V5M16 18v-9M21 18v-3', file='M6 3h9l4 4v14H6zM14 3v5h5M9 12h7M9 16h7'
const icons = {Sources:db,'Data sources':db,Ingestion:inbox,Kafka:log,'Kafka broker':log,Storage:lake,Processing:spark,Spark:spark,Consumption:bars,Warehouse:'M3 21V9l9-5 9 5v12M2 21h20M8 21v-7h8v7',Generator:'M3 4h18v16H3zM7 9l3 3-3 3M13 15h4',Alert:'M6 16v-5a6 6 0 0 1 12 0v5l2 2H4zM10 21h4','63,706 raw events':'M4 6h16M4 10h16M4 14h16M4 18h10',Clean:'M3 4h18l-7 8v6l-4 2v-8z',Transform:'M4 7h14l-3-3M20 17H6l3 3',Aggregate:'M18 5V4H6l6 8-6 8h12v-1','One chart':'M3 3v18h18M7 15l4-4 3 3 5-6',Producer:'M4 12h14M13 6l6 6-6 6',Consumer:'M20 12H6M11 6l-6 6 6 6',Driver:'M3 12a9 9 0 1 0 18 0a9 9 0 1 0-18 0M10 12a2 2 0 1 0 4 0a2 2 0 1 0-4 0M3 12h7M14 12h7M12 14v7','Cluster manager':'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',Executors:'M6 6h12v12H6zM9 2v4M15 2v4M9 18v4M15 18v4M2 9h4M2 15h4M18 9h4M18 15h4',Structured:'M3 4h18v16H3zM3 10h18M3 15h18M9 4v16',Semi:'M8 3H7a2 2 0 0 0-2 2v4l-2 3 2 3v4a2 2 0 0 0 2 2h1M16 3h1a2 2 0 0 1 2 2v4l2 3-2 3v4a2 2 0 0 1-2 2h-1',Unstructured:'M3 4h18v16H3zM3 16l5-5 4 4 3-3 6 6M15 9a1.5 1.5 0 1 0 0-.1',Http:'M3 12a9 9 0 1 0 18 0a9 9 0 1 0-18 0M3 12h18M12 3c3 3.5 3 14.5 0 18M12 3c-3 3.5-3 14.5 0 18',File:file,Cdc:db,Broker:log,Dashboard:bars,PostgreSQL:db,HDFS:lake,'Spark batch':spark}
function Icon({name}) { return icons[name]?<svg className="icon" viewBox="0 0 24 24" aria-hidden="true"><path d={icons[name]}/></svg>:null }
function Node({label, children, tone = ''}) { return <div className={`node ${tone}`}><strong><Icon name={label}/>{label}</strong>{children && <div>{children}</div>}</div> }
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
 return <div className="cover-layout"><h1>From Raw Data to Value</h1><p className="lead">The yitech Big Data pipeline: how one shopper’s click becomes revenue on a sales dashboard.</p></div>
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
 return <div className="cover-layout section-hero"><div><h1>End-to-End Demo</h1><p className="lead">E-commerce sales analytics, from a seeded shop generator to a live sales dashboard.</p></div><img className="section-illustration hero-art" src={heroDemo} alt="Two suited cartoon characters walking side by side, one carrying a briefcase, the other a paper bag"/></div>
}

// ---------- Part 1–2: Data & Ingestion ----------
function Storyline() {
 return <><p className="lead">Every keyword in this seminar is a component or a concept inside one link of this chain.</p><Chain nodes={[['Sources','A seeded shop generator: views, carts, orders, payments'],['Ingestion','Python producer, straight to Kafka'],['Kafka','Buffer: one topic per run, 3 partitions','teal'],['Processing','Spark Structured Streaming every 5 s','model'],['Storage','Parquet on HDFS + PostgreSQL'],['Consumption','Streamlit dashboard, Spark batch reports','output']]}/><p className="takeaway">Data is produced, collected, buffered and distributed, processed, stored, and consumed.</p><p>Our running question: <strong>which products sell the most units, which earn the most revenue, and how quickly does the dashboard know?</strong> The demo at the end answers it with this exact chain.</p><Note>Two current facts to state correctly: Kafka 4.x no longer uses ZooKeeper (KRaft only, since Kafka 4.0 in March 2025), and Spark is on the 4.x line (ANSI SQL on by default, VARIANT type, Spark Connect). This project deliberately pins Spark 3.5.6 and Confluent Platform 7.5 (Kafka 3.5, still with ZooKeeper), as the project brief requires; the concepts in this seminar carry over unchanged.</Note></>
}
const rawLine = `{"event_id": "52c2a44b-f3f4-4d53-9120-c1b71b2391f0",
 "run_id": "e2e1",
 "event_type": "ORDER",
 "event_time": "2026-12-01 00:18:42.818",
 "session_id": "S-76e26e93-e62a",
 "product_id": "  p023 ",
 "order_id": "O-f816ee8a-7cc2",
 "quantity": "2",
 "unit_price": "220000",
 "discount_amount": "0",
 "payment_method": null,
 "status": "Placed",
 "sent_at": "2026-12-03T08:23:34.184Z"}`
function RawData() {
 return <><p className="lead">Data exactly as the source produced it, before any cleaning, validation, or reshaping.</p><div className="columns"><div><h2>One raw order event, as read from Kafka</h2><Code>{rawLine}</Code><div className="tool-tags"><span>Padded, lower-case product ID</span><span>Numbers sent as strings</span><span>Mixed-case type and status</span></div></div><div><h2>Captured as-is</h2><div className="mini-flow"><span>The generator produces every shop event to Kafka</span><b>↓ Spark keeps the original string as raw_value</b><span>Kafka keeps it 7 days; rejected rows keep it in quarantine</span></div><p>Raw data is the <strong>single source of truth</strong>. When business logic changes or a bug is found, you can re-run processing from it.</p></div></div><Note>In the medallion pattern, the bronze (raw) layer retains the original input, so downstream tables can be rebuilt without going back to the source system. This event is real (run e2e1). It received the generator’s 3% “dirty format” noise on purpose; Spark repairs it rather than rejecting it.</Note></>
}
function DataTypes() {
 return <><div className="toolboxes three"><section><h2><Icon name="Structured"/>Structured</h2><p>Fixed schema: rows and columns with defined types.</p><div className="tool-tags"><span>Relational tables</span><span>Fixed-column CSV</span></div><p><code>products(product_id, product_name, category, brand, list_price)</code></p><p className="where">The catalog CSV, PostgreSQL tables such as <code>order_lines</code></p></section><section><h2><Icon name="Semi"/>Semi-structured</h2><p>Self-describing keys or tags; flexible, nested schema.</p><div className="tool-tags"><span>JSON</span><span>XML</span><span>Avro</span><span>key=value logs</span></div><p>Shop events (view, add_to_cart, checkout, order, payment) as JSON</p><p className="where">Kafka topics, data lake, document DBs</p></section><section><h2><Icon name="Unstructured"/>Unstructured</h2><p>No predefined data model.</p><div className="tool-tags"><span>Images</span><span>Video</span><span>Audio</span><span>PDFs</span><span>Free text</span></div><p>Product photos, customer reviews, support chats</p><p className="where">Object storage (S3), ML/AI pipelines</p></section></div><p className="takeaway">The type decides where data lives and how it is processed. Warehouses favour structured data; lakes accept all three.</p><Note>Spark 4.0 added a VARIANT type specifically for semi-structured data. Variety, one of the V’s on the next slide, is largely about handling all three at once. This project handles the first two; reviews and photos would be the next step (sentiment, visual search).</Note></>
}
function FiveVs() {
 return <><p className="lead">“Big” starts where one machine’s storage, memory, or throughput can no longer keep up.</p><div className="columns scale"><p><strong>Small data</strong> fits on one machine (MB–GB): Excel, pandas, a single PostgreSQL.</p><p><strong>Big data</strong> is TB–PB or high-rate streams: Kafka, Spark, HDFS or object storage.</p></div><Table head={['V','Meaning','Pipeline implication','In our pipeline']} rows={[['Volume','Amount of data','Distributed storage (HDFS/S3), partitioning','Batch tests up to 2 M events'],['Velocity','Speed of generation and processing','Streaming ingestion (Kafka), Structured Streaming','200, 500, 1,000 events/s'],['Variety','Diversity of formats and sources','Schema handling, serialization formats, lake storage','Catalog CSV + five JSON event types'],['Veracity','Trustworthiness, accuracy, consistency','Cleaning, validation, deduplication (silver layer)','1,240 duplicates, 302 invalid, 179 late'],['Value','Business usefulness extracted','Aggregation, BI, ML, alerting (gold layer)','Top products, funnel, combos']]}/><Note>Present the 5 V’s as a teaching framework, not a formal standard. Only Volume, Velocity and Variety come from Doug Laney’s 2001 META Group paper; Veracity and Value were added later by others, and lists vary by author. Laney himself has said veracity is “not [a] measure of bigness,” though it matters for most data. Be honest: one demo run (about 64,000 events) is small data. The point is that the same code runs unchanged on a bigger cluster. The noise is planted: 2% duplicates, 2% late (2–25 minutes), 0.5% malformed JSON, 3% dirty formats.</Note></>
}
function PushPull() {
 return <><div className="columns"><section className="comparison"><h2>Push: the sender initiates</h2><p>Our generator producing to Kafka; a payment gateway calling a webhook.</p><Code>{`self.p.produce(self.topic, value=value, key=key)
# key = session_id, value = the JSON event`}</Code><p><strong>+</strong> Low latency; the sender controls timing.</p><p><strong>−</strong> The receiver can be overwhelmed.</p></section><section className="comparison"><h2>Pull: the receiver initiates</h2><p>Spark fetching from the topic; a batch job querying an orders DB; Prometheus scraping.</p><Code>{`.option("maxOffsetsPerTrigger", 50000)
.trigger(processingTime="5 seconds")`}</Code><p><strong>+</strong> The receiver controls the pace (natural backpressure); easy replay.</p><p><strong>−</strong> Polling overhead; latency depends on the poll interval.</p></section></div><div className="pipeline"><Node label="Producer">Python generator</Node><span className="connector">push →</span><Node label="Kafka broker" tone="teal">ecommerce-events.e2e1</Node><span className="connector">← pull</span><Node label="Consumer" tone="model">Spark, every 5 s</Node></div><p className="takeaway">Kafka uses both, so a slow consumer never slows producers: they “never need to wait for consumers.”</p><Note>Source vs destination: the same system can be both. Kafka is a destination (sink) for the generator and a source for Spark. During the promo phase (traffic ×2.5) the burst waits in Kafka; Spark still takes at most 50,000 offsets per 5-second micro-batch. Sources care about minimal impact on the producing system; destinations about format, schema, partitioning, and idempotent writes.</Note></>
}
function BatchStreamIngestion() {
 return <><Table className="pair" head={['','Batch ingestion','Streaming ingestion']} rows={[['Unit','Large chunks on a schedule (hourly, daily)','Continuous: event by event, or micro-batch'],['Latency','Minutes to hours','Milliseconds to seconds'],['Tools','Scheduled SQL exports, file drops, Airflow + Spark batch','Kafka, Debezium, Spark Structured Streaming'],['Best for','Reports, historical loads, cost efficiency','Live sales dashboards, fraud detection, real-time personalisation'],['Example',<>Nightly export of the <code>orders</code> table</>,'Every shop event produced to Kafka within a second']]}/><p className="takeaway">Our dashboard needs streaming: a nightly batch would show the 60-minute promo spike the next morning, after the promotion is over.</p><Note>This project can also ingest the same topic in batch: make kafka-batch reads the topic from earliest to latest with the same transform and the same HDFS and PostgreSQL writes. Batch mode has no watermark, so late events are still counted there.</Note></>
}
const kafkaEvent = `topic:      ecommerce-events.e2e1   partition 0, offset 890
key:        "S-76e26e93-e62a"        (the session_id)
value:      {"event_id":"52c2a44b-…","event_type":"ORDER","product_id":"  p023 ",…}
timestamp:  set by the producer when sending
headers:    none in this project`
function EventMessageRecord() {
 return <FlipCard question="Event, message, record: are they three different things?"><p className="lead">In Kafka discussions the words are largely interchangeable. Conceptually, they are three views of one fact.</p><div className="toolboxes three"><section><h2>Event = meaning</h2><p>A fact that “something happened”: a shopper ordered 2 thermos bottles.</p></section><section><h2>Message = transport</h2><p>The event wrapped for a messaging system: payload plus headers or metadata.</p></section><section><h2>Record = storage</h2><p>The serialized unit stored in a log, file, or table.</p></section></div><h2>A Kafka event has a key, value, timestamp, and optional headers</h2><Code>{kafkaEvent}</Code><Note>The Kafka documentation: an event “records the fact that ‘something happened’ in the world or in your business. It is also called record or message in the documentation.” The record shown is real (run e2e1); the value is abbreviated. Partition and offset were read back from the clean Parquet, where Spark stores them as kafka_partition and kafka_offset.</Note></FlipCard>
}
function Serialization() {
 return <><p className="lead">Serialization turns in-memory objects into bytes for transport and storage; deserialization reverses it.</p><Table head={['','JSON','Avro','Protobuf']} rows={[['Encoding','Text','Binary','Binary'],['Schema','None required (optionally JSON Schema)','Required, defined in JSON',<>Required: <code>.proto</code> IDL + code generation</>],['Human-readable','Yes','No','No'],['Size / speed','Largest, slowest','Compact, fast','Compact, very fast'],['Schema evolution','No enforcement','Strong: reader/writer resolution, defaults, aliases',<>Strong: stable field numbers, <code>reserved</code></>],['Typical use','Web APIs, logs, prototyping, demos','Kafka + Schema Registry, lake ingestion','gRPC, microservices, polyglot systems']]}/><p className="takeaway">This project sends JSON: readable on screen, and it lets the generator plant malformed records on purpose. Production Kafka pipelines usually move to Avro or Protobuf with a Schema Registry.</p><Note>A Schema Registry enforces compatibility and cuts message size. Avro readers resolve differences between the writer’s schema and the reader’s schema, which enables schema evolution. Protobuf identifies fields by number, and “Field numbers should never be reused.” With a registry, most of the 302 invalid events in run e2e1 would be rejected at the producer instead of in Spark.</Note></>
}
const cdcEvent = `{ "op": "u",
  "before": { "order_id": "O-123", "status": "placed" },
  "after":  { "order_id": "O-123", "status": "cancelled" },
  "source": { … } }`
function CollectionMethods() {
 return <><div className="toolboxes"><section><h2><Icon name="Http"/>HTTP API</h2><p>The source exposes (pull) or the collector exposes (push) a REST endpoint. Best for SaaS data, low-to-medium volume.</p><p>A payment gateway calls our webhook with each payment result.</p></section><section><h2><Icon name="File"/>File-based collection</h2><p>Files land on SFTP, S3, or a shared folder, or an agent tails a growing file.</p><p>The product catalog arrives as a CSV file: this project writes <code>products.csv</code> per run.</p></section><section><h2><Icon name="Cdc"/>CDC: change data capture</h2><p>Reads the database’s <strong>transaction log</strong> instead of querying tables. Debezium (on Kafka Connect) streams each change to Kafka.</p><Code>{cdcEvent}</Code></section><section><h2><Icon name="Broker"/>Message broker</h2><p>Kafka, RabbitMQ, Pulsar: decouple producers from consumers; many consumers subscribe independently.</p><p>Kafka is the de facto choice for high-throughput ingestion because it also <strong>stores and replays</strong> the stream. <strong>This project:</strong> the generator is itself a Kafka producer, with no agent or CDC in between.</p></section></div><Note>Debezium reads the WAL in PostgreSQL, the binlog in MySQL, and redo logs via LogMiner in Oracle. Each change event carries an operation code (c create, u update, d delete, r snapshot read) plus before/after state and source metadata; the row values above are illustrative. CDC benefits: low latency, captures deletes, no polling load on tables. In a real shop, clickstream, order-DB changes, and payment webhooks would all land in Kafka; here one seeded generator plays all three.</Note></>
}

// ---------- Part 3–4: Kafka & Storage ----------
function WhyKafka() {
 return <FlipCard question="Why not connect every source straight to every destination?"><div className="columns"><section className="comparison"><h2>Without a broker</h2><p>Every source connects to every destination: <strong>N × M point-to-point integrations</strong>.</p><p>A slow or failed consumer can block the sender or lose data.</p></section><section className="comparison"><h2>With Kafka in the middle</h2><p><strong>Decoupling:</strong> producers and consumers are “fully decoupled and agnostic of each other.”</p><p><strong>Replay:</strong> “events are not deleted after consumption.”</p><p><strong>Fan-out:</strong> one topic feeds Spark’s clean and invalid queries, a batch re-read, and could feed a fraud service at once.</p><p><strong>Scale and fault tolerance:</strong> partitioning plus replication.</p></section></div><p className="takeaway">Kafka is a durable, scalable buffer: publish and subscribe, store, and process streams of events.</p></FlipCard>
}
// [partition, broker, events written, next offset for query clean, next offset for query invalid]: illustrative positions
const partitions=[['P0','broker 1',7,6,5],['P1','broker 1',6,5,4],['P2','broker 1',8,7,6]]
function KafkaArchitecture() {
 return <><div className="kafka-map"><div className="kafka-col"><h2>Producers <span>push</span></h2><Node label="Generator">This demo</Node><Node label="Web & app">Real shop: clickstream</Node><Node label="Debezium">Real shop: order DB</Node><Node label="Payment gateway">Real shop: payments</Node></div><span className="connector">→</span><section className="topic"><h2>Topic <code>ecommerce-events.e2e1</code> <span>3 partitions</span></h2>{partitions.map(([p,broker,n,a,b])=><div className="partition" key={p}><span className="partition-label"><strong>{p}</strong>{broker}</span><ol>{Array.from({length:n},(_,i)=><li key={i} className={i===a?'next-a':i===b?'next-b':''}>{i}</li>)}<li className="append" aria-label="new events append here">→</li></ol></div>)}<p className="kafka-legend"><span className="next-a">n</span> next offset for query clean <span className="next-b">n</span> next offset for query invalid (each in its own checkpoint)</p></section><span className="connector">→</span><div className="kafka-col"><h2>Spark queries <span>pull</span></h2><Node label="query clean" tone="model">Valid rows → HDFS + PostgreSQL</Node><Node label="query invalid" tone="teal">Same events, its own offsets</Node></div></div><p className="takeaway">Each partition is an ordered, append-only log and the unit of parallelism. Spark keeps each query’s offsets in its checkpoint, not in a consumer group.</p><p>Since Kafka 4.0, <strong>no ZooKeeper</strong>: a Raft quorum of controller nodes keeps cluster metadata (KRaft mode). This project still runs Kafka 3.5 with ZooKeeper, as the brief requires.</p><Note>The 4.0 upgrade notes: “Apache Kafka 4.0 only supports KRaft mode - ZooKeeper mode has been removed.” Metadata lives in an internal replicated log, __cluster_metadata. ZooKeeper-based clusters must first migrate to KRaft on the 3.9 bridge release; the 4.x line continues (the Kafka site lists releases through 4.4). 4.0 also gave early access to Queues for Kafka (KIP-932, share groups). The Spark Kafka source does not commit offsets to Kafka, so kafka-consumer-groups --list stays empty for this project. The demo uses 1 broker; production uses at least 3. Offset positions in the picture are illustrative; the real ones are on the next slide.</Note></>
}
function KeyOffsetRetention() {
 return <><div className="toolboxes three"><section><h2>Message key</h2><p>Events with the same key go to the same partition, and are read in exactly the order written.</p><p>We key by <code>session_id</code>, so one shopper’s view → cart → checkout → order → payment stay in order.</p><p>No key: events spread across partitions; ordering only per partition.</p></section><section><h2>Offset</h2><p>A sequential ID per event within a partition: 0, 1, 2 …</p><p>Spark saves the next offsets to read in each query’s checkpoint on HDFS. Run e2e1, final batch:</p><Code>{`{"ecommerce-events.e2e1":
  {"0":42255,"1":42405,"2":42752}}`}</Code></section><section><h2>Retention</h2><p>How long or how much Kafka keeps, per topic, whether or not anyone consumed it.</p><p><code>log.retention.hours</code> defaults to <strong>168 (7 days)</strong>, which this project sets explicitly; <code>log.retention.bytes</code> defaults to −1 (no limit).</p><p>Kafka deletes whole segments, not single messages.</p></section></div><p className="takeaway">Replication copies each partition to several brokers. A common production setting is a replication factor of 3; our single broker means a factor of 1.</p><Note>The offsets add up to 127,412 = 2 × 63,706: the run was sent once and then replayed in full for the recovery test, and every record stays in the topic. A Kafka consumer group would instead commit its offsets to the internal __consumer_offsets topic. Log compaction (cleanup.policy=compact) instead keeps the latest value per key.</Note></>
}
function DeleteOnRead() {
 return <FlipCard question="Does Kafka delete a message once it is read?"><p className="lead">No. Reading only moves the reader’s offset. Retention decides when old data goes.</p><div className="columns"><section className="comparison"><h2>What reading does</h2><p>Spark pulls events and records the offsets it finished in <strong>its checkpoint</strong> on HDFS.</p><p>The <code>invalid</code> query reads the same events independently, with its own checkpoint.</p><p>Restart the job with the same checkpoint and it resumes from the next offset.</p></section><section className="comparison"><h2>What removes data</h2><p>The topic’s <strong>retention</strong>: time (default 168 hours, 7 days) or size.</p><p>Kafka deletes <strong>whole log segments</strong>, not individual messages.</p><p>Or <strong>compaction</strong>: keep only the latest value per key.</p></section></div><p className="takeaway">Kafka makes replay possible; idempotent sinks make it safe. Restarting Spark and resending all of run e2e1 left revenue unchanged.</p></FlipCard>
}
function StorageCompare() {
 return <><Table className="storage" head={['','Operational database','Data warehouse','Data lake','Lakehouse']} rows={[['Purpose','Run the application: insert and update single rows','Analyse history across the business','Keep everything in its original format','Warehouse features directly on lake files'],['Data','Current state','Cleaned, structured, historical','Raw, all types','All types, with table semantics'],['Schema','Normalised for consistency','Schema-on-write; star/snowflake','Schema-on-read','Enforced on tables, flexible underneath'],['Typical use','“Insert order #123”','“Revenue by region by month for 3 years”','Data engineers, data scientists','Both analysts and engineers'],['Examples','PostgreSQL, MySQL, Oracle','Redshift, BigQuery, Snowflake, Synapse','S3 / HDFS + files','Delta Lake, Iceberg, Hudi on S3'],['In this project','PostgreSQL 16 as the dashboard’s serving store','None: PostgreSQL plays the serving role','Parquet on HDFS','Not yet: the production next step']]}/><p className="takeaway">Lakehouse: an open table format on lake files adds ACID transactions, schema evolution, time travel, updates and deletes.</p><Note>2025–2026: the Apache Iceberg v3 spec adds deletion vectors, a variant type, row lineage, geospatial types and nanosecond timestamps. Delta Lake 4.0 shipped alongside Spark 4.0, and Delta’s UniForm lets one table be read as both Delta and Iceberg. The formats are converging, so the choice is becoming less of a lock-in decision. Risks: a lake without governance becomes a “data swamp”; a warehouse is rigid and costly for raw or unstructured data.</Note></>
}
function LakeVsDatabase() {
 return <FlipCard question="Is a data lake just a big database?"><div className="columns"><section className="comparison"><h2>A database runs the application</h2><p>Many small, fast transactions on the <strong>current state</strong>.</p><p>Structure is defined up front, normalised for consistency.</p><p>Here PostgreSQL holds <code>order_lines</code> and <code>sales_minute</code> and answers the dashboard every 10 seconds.</p></section><section className="comparison"><h2>A lake keeps files</h2><p>Large volumes in open formats, structured to unstructured, on cheap storage (HDFS, S3).</p><p><strong>Schema-on-read:</strong> structure is applied when data is read, not when written.</p><Code>{'hdfs://namenode:9000/data/ecommerce/clean/events/run_id=e2e1/event_date=2026-12-01/'}</Code></section></div><p className="takeaway">A lake stores; an engine such as Spark brings the compute. Without governance, it becomes a “data swamp.”</p></FlipCard>
}
function Medallion() {
 return <><p className="lead">“Incrementally and progressively improve the structure and quality of data as it flows through each layer.”</p><div className="medallion">{[['Bronze','raw','Kafka topic ecommerce-events.<run> + quarantine raw_value','The JSON exactly as produced; rejected rows keep raw_value and a reason','bronze'],['Silver','cleaned, validated','clean/events Parquet: event_id, event_type, product_id, quantity, unit_price, net_revenue, …','Parse, normalize, enrich with the catalog, validate, dedupe within the watermark','silver'],['Gold','business-ready','sales_minute(run_id, window_start, product_id, units, gross, discount, net)','Sums per minute × product, KPI reports, association_rules','gold']].map(([name,kind,example,ops,tone],i)=><React.Fragment key={name}>{i>0&&<span className="connector">→</span>}<section><Node label={`${name} · ${kind}`} tone={tone}><code>{example}</code></Node><p>{ops}</p></section></React.Fragment>)}</div><p className="takeaway">Veracity is earned in silver; value is delivered from gold.</p><Note>Databricks term, also called “multi-hop”: “bronze (raw), silver (validated), and gold (enriched)” layers. Names are the project’s real ones. Strictly, the PostgreSQL tables order_lines, payments and session_events are silver-grade rows copied into the serving database; sales_minute, the batch reports and association_rules are the gold layer.</Note></>
}
function KeepRaw() {
 return <FlipCard question="Why keep raw data if we clean it later?"><p className="lead">Because cleaning rules change, and bugs get found. Raw data lets you rebuild.</p><div className="columns"><section className="comparison"><h2>Rebuild without the source</h2><p>Bronze retains the original input, so silver and gold tables can be <strong>rebuilt from it</strong> without going back to the source system.</p><p>New business logic? Re-run processing over history.</p></section><section className="comparison"><h2>Kafka is not the archive</h2><p>Kafka keeps events only for its <strong>retention period</strong> (168 hours here).</p><p>In this project, bronze is the topic plus <code>raw_value</code> in the quarantine, and any run can be regenerated from its seed. A production system would add a <strong>raw archiver</strong> that lands every event on cheap storage.</p></section></div><p className="takeaway">Load raw first, transform later: the ELT habit. This demo leans on Kafka and the seed instead; production should not.</p></FlipCard>
}
function HdfsObjectStorage() {
 return <><div className="columns"><section className="comparison"><h2>HDFS</h2><p>A <strong>NameNode</strong> holds metadata (namespace, block locations); <strong>DataNodes</strong> store the blocks.</p><p>Files split into large blocks (“a typical block size … is 128 MB”), each commonly replicated 3 times.</p><p>Compute and storage co-located; the NameNode’s metadata limits scaling.</p><p><strong>This project:</strong> Hadoop 3.2.1, 1 NameNode + 1 DataNode, so no real second copy.</p></section><section className="comparison"><h2>Object storage: S3, MinIO</h2><p><strong>Objects</strong> (bytes + metadata) in <strong>buckets</strong>, addressed by key over HTTP APIs.</p><p>Practically unlimited scale; storage decoupled from compute.</p><p>The <strong>S3 API</strong> is the de facto standard that Spark, Iceberg, and Delta all speak.</p><p>Today: the default for cloud data lakes and lakehouses.</p></section></div><p className="takeaway">We use HDFS because the brief asks for it. New lakes usually pick S3-compatible storage; self-hosted MinIO is no longer a default choice.</p><Note>MinIO’s open-source Community Edition entered maintenance mode on December 3, 2025 (README commit); on February 12, 2026 the README said “THIS REPOSITORY IS NO LONGER MAINTAINED,” and the repository was archived on April 25, 2026 (some sources say February 13). These dates come from secondary sources. For new production, evaluate Ceph, Garage, SeaweedFS, a cloud S3 service, or a commercial MinIO license.</Note></>
}

// Strength (+), weakness (−) or mixed (±): the symbol carries the meaning, colour only reinforces it
const marks={'+':'pro','−':'con','±':'mixed'}
const marked=cell=><><span className={`mark ${marks[cell[0]]}`}>{cell[0]}</span>{cell.slice(2)}</>
function HdfsObjectStorageTradeoffs() {
 return <><Table className="pair storage-tradeoffs" head={['','HDFS','Object storage (S3-compatible)']} rows={[['Scaling','− The NameNode keeps all metadata in RAM; millions of small files hurt','+ Practically unlimited; no single metadata server'],['Compute vs storage','− Coupled: more disk means more servers','+ Decoupled: scale Spark and storage separately'],['Cost and operations','− Servers run 24/7; you operate NameNode HA, DataNodes and disks','+ Pay per GB stored; managed for you in the cloud'],['Commits and checkpoints','+ Atomic rename: Spark file commits and streaming checkpoints are cheap','− Rename is copy + delete: needs S3A committers; checkpoints are slower'],['Latency and small files','+ Low per-operation latency; cheap appends','− Every call is an HTTP request; listings are slower'],['Durability','± Usually 3 replicas on your own nodes (only 1 in this project)','+ Very high durability, replication handled by the provider'],['Where it runs','+ On-premise without any cloud; Spark can read local blocks','± Cloud, or self-hosted (Ceph, SeaweedFS, Garage)'],['Ecosystem','− The classic Hadoop stack','+ The S3 API is the standard for Iceberg, Delta and Trino']].map(([aspect,...cells])=>[aspect,...cells.map(marked)])}/><p className="takeaway">Object storage wins on scale, cost and ecosystem; HDFS wins on cheap atomic commits and on-premise simplicity. That is why streaming checkpoints on S3 need extra care.</p><Note>Amazon S3 has been strongly consistent for reads after writes and listings since December 2020, so the old eventual-consistency caveat no longer applies; the missing piece is an atomic rename, which the S3A committers work around. In this project the brief requires HDFS; moving to object storage would mean s3a:// paths, the hadoop-aws library, an S3A committer, and a self-hosted store such as SeaweedFS or Garage (not MinIO Community Edition, now unmaintained).</Note></>
}

// ---------- Part 5–6: Processing & Consumption ----------
function Refine() {
 return <><p className="lead">Raw data is incomplete, inconsistent, duplicated, mixed-format, and too granular for business questions.</p><Chain nodes={[['63,706 raw events','Run e2e1 at 500 events/s'],['Clean','Remove 1,240 duplicates, 302 invalid, 179 too late'],['Transform','Normalize, enrich with the catalog, compute revenue','teal'],['Aggregate','sales_minute: units and revenue per minute × product','model'],['One chart','Top 10 products by units or revenue','output']]}/><Table className="pair" head={['','ETL: transform, then load','ELT: load, then transform']} rows={[['Transformation runs','In a separate engine, before the target','Inside the warehouse or lakehouse (SQL, Spark)'],['Raw data kept?','Often not','Yes: the bronze layer'],['Fits','Traditional warehouses, strict schemas, masking before load','Cloud warehouses, lakes, lakehouses, medallion'],['Tools','Informatica, SSIS, Spark jobs before load','dbt, Spark SQL, BigQuery or Snowflake SQL'],['This project','Closer to ETL: Spark transforms, then loads HDFS and PostgreSQL','Raw survives only in Kafka (7 days) and the quarantine']]}/><Note>Exact accounting for run e2e1: 63,706 − 1,240 − 302 − 179 = 61,985 clean rows.</Note></>
}
function BatchStreamProcessing() {
 return <><div className="columns"><section className="comparison"><h2>Batch: bounded data</h2><p>A day’s files. Minutes to hours. Simpler, easy to rerun.</p><Code>{`SELECT product_id, product_name,
       SUM(quantity) AS units, SUM(net_revenue) AS net_revenue
FROM valid_lines              -- placed orders only
GROUP BY product_id, product_name
ORDER BY units DESC LIMIT 10`}</Code><p><code>make sql</code>: top products for any past period, from Parquet on HDFS.</p></section><section className="comparison"><h2>Stream: unbounded events</h2><p>Continuously arriving. Milliseconds to seconds. State, late data, exactly-once concerns.</p><Code>{`spark.readStream.format("kafka")
  .option("subscribe", "ecommerce-events.e2e1")
  .option("startingOffsets", "earliest")
  .load()`}</Code><p>The dashboard’s numbers move with every 5-second micro-batch.</p></section></div><p className="takeaway">Structured Streaming: write a streaming query like a batch query; Spark runs it incrementally.</p><Note>By default Structured Streaming uses a micro-batch engine, “achieving end-to-end latencies as low as 100 milliseconds and exactly-once fault-tolerance guarantees” via checkpointing and write-ahead logs. Key concepts: event-time windows, watermarks, output modes (append, update, complete), checkpoint location. Measured here at 500 events/s: sent_at to committed in PostgreSQL p50 7.6 s, p95 11.6 s. The batch query is abbreviated from spark-apps/sql/f7_queries.sql.</Note></>
}
function Spark() {
 return <><p className="lead">A distributed engine for large-scale data processing, with APIs in Python (PySpark), Scala, Java, SQL, and R.</p><div className="pipeline"><Node label="Driver" tone="model">Runs main() inside the spark-master container (spark-submit), sends tasks</Node><span className="connector">⇄</span><Node label="Cluster manager">Spark standalone master: allocates cores (also YARN or Kubernetes)</Node><span className="connector">→</span><Node label="Executors" tone="teal">On 2 workers (3 cores, 3 GB each); the stream job takes 2 cores</Node></div><div className="toolboxes four"><section><h2>RDD</h2><p>Original low-level, immutable, partitioned collection; rebuilt from lineage. Rarely written directly.</p></section><section><h2>DataFrame</h2><p>Distributed table with typed columns, optimised by Catalyst. The recommended API.</p></section><section><h2>Spark SQL</h2><p>SQL directly on DataFrames and tables; the same engine.</p></section><section><h2>Structured Streaming</h2><p>Stream processing built on the Spark SQL engine.</p></section></div><p className="takeaway">Spark 4.x: ANSI SQL on by default, Java 17, VARIANT type, Spark Connect thin client. This project pins 3.5.6.</p><Note>Spark 4.0 (May 23, 2025): invalid casts and divide-by-zero now raise errors instead of returning NULL; also transformWithState. Spark 4.1 (December 16, 2025) added Spark Declarative Pipelines and a Real-time Mode for Structured Streaming. The Apache Spark News page lists 4.3.0 (October 30, 2026) as latest. This project runs Spark 3.5.6 with Java 17 and Python 3.11, with the Kafka connector jars baked into the image (spark-sql-kafka-0-10_2.12-3.5.6, kafka-clients 3.4.1). UIs: master on 8080 (host port 26080), the first application on 4040 (host 26040).</Note></>
}
function SparkRole() {
 return <><p className="lead">Kafka moves the data, HDFS and PostgreSQL keep it; Spark is where raw events become clean data and business numbers.</p><div className="spark-role-flow"><Chain nodes={[['Kafka','Raw JSON events','teal'],['Spark','Clean · aggregate · write','model'],['HDFS','Parquet, quarantine, checkpoints'],['PostgreSQL','Serving tables for the dashboard','output']]}/></div><div className="toolboxes three spark-role"><section><h2>Clean and validate</h2><p>Cast and normalise dirty fields: <code>" p001 "</code> → <code>P001</code>, <code>"2"</code> → <code>2</code>.</p><p>Unfixable records go to the quarantine with a reason. Duplicate <code>event_id</code>s and events later than the 10-minute watermark are dropped.</p></section><section><h2>Micro-batch stream every 5 seconds</h2><p>Structured Streaming’s default engine: each trigger (<code>processingTime='5 seconds'</code>) processes the new offsets as one small batch, at most 50,000 per trigger (<code>maxOffsetsPerTrigger</code>).</p><p>Units and revenue per minute × product, written to HDFS and in one PostgreSQL transaction. A checkpoint lets a restart resume without loss or double counting.</p></section><section><h2>Analyse in batch</h2><p>Re-read clean Parquet for Spark SQL reports (<code>make report</code>, <code>make sql</code>), FP-Growth association rules (<code>make rules</code>), streaming-vs-batch reconciliation (<code>make reconcile</code>) and file compaction (<code>make compact</code>).</p></section></div><p className="takeaway">One engine, one set of business definitions (spark-apps/common): streaming, SQL and machine learning all compute revenue the same way.</p><Note>The streaming job holds 2 of the 6 cluster cores until stopped. Idempotent writes (ON CONFLICT) plus checkpoints are what make replays safe. make reconcile checks that the dashboard numbers equal a batch recomputation. This is micro-batch streaming, not per-event processing: measured end-to-end latency is p50 7.6 s / p95 11.6 s at 500 events/s. Spark’s experimental continuous mode, Spark 4.1’s real-time mode, or engines such as Flink and Kafka Streams process event by event. Spark tags each line with its minute (window_start); the per-minute sums are added inside the PostgreSQL transaction, from newly inserted rows only.</Note></>
}
const kafkaSourceCode = `spark.readStream.format("kafka")
  .option("kafka.bootstrap.servers", "kafka:9092")
  .option("subscribe", "ecommerce-events.<run_id>")
  .option("startingOffsets", "earliest")  # only without a checkpoint
  .option("maxOffsetsPerTrigger", 50000)
  .option("failOnDataLoss", "false")`
function SparkReadsKafka() {
 return <><div className="toolboxes three kafka-read"><section><h2>1. Driver asks Kafka for the latest offsets</h2><p>For each partition of <code>ecommerce-events.&lt;run_id&gt;</code> (3 partitions), at every 5-second trigger.</p></section><section><h2>2. Driver plans a range per partition</h2><p>From the last processed offset, kept in the checkpoint, to the latest; capped by <code>maxOffsetsPerTrigger</code>: 50,000 per batch in total, split across partitions.</p></section><section><h2>3. Writes the plan first</h2><p>The ranges go to the checkpoint file <code>offsets/&lt;batch&gt;</code> on HDFS before any work starts: a write-ahead log.</p></section><section><h2>4. One task per Kafka partition</h2><p>Each task, on an executor, pulls its range straight from the broker. Rows arrive as key, value (bytes), topic, partition, offset, timestamp; <code>from_kafka</code> casts value to a string.</p></section><section><h2>5. Process and write</h2><p>Transform, then <code>foreachBatch</code> writes Parquet to HDFS and one PostgreSQL transaction.</p></section><section><h2>6. Then marks it done</h2><p><code>commits/&lt;batch&gt;</code> is written. On restart, a planned but uncommitted batch re-runs with the same ranges; idempotent writes (<code>ON CONFLICT</code>) make that safe.</p></section></div><div className="columns"><Code>{kafkaSourceCode}</Code><p className="takeaway">Spark pulls; Kafka never pushes to Spark. The checkpoint, not a Kafka consumer group, is the source of truth for what has been read.</p></div><Note>Abbreviated from spark-apps/streaming/sales_streaming.py. Each of the two queries (clean, invalid) runs these steps on its own, with its own checkpoint. Spark’s Kafka source does not commit offsets to a consumer group; it uses an auto-generated group id, which is why Kafka UI shows no lag for it and the Control Center reads the checkpoint instead. startingOffsets only applies to a fresh checkpoint. failOnDataLoss=false skips offsets that retention already deleted instead of failing. The batch job (kafka_batch_ingest.py) uses spark.read with explicit startingOffsets / endingOffsets for a bounded range.</Note></>
}
const mergeSql = `WITH ins AS (INSERT INTO order_lines …
             ON CONFLICT (run_id, event_id) DO NOTHING RETURNING …)
INSERT INTO sales_minute AS s …
SELECT … FROM ins WHERE order_status = 'placed' GROUP BY …
ON CONFLICT (run_id, window_start, product_id)
DO UPDATE SET units = s.units + EXCLUDED.units, …`
function SparkWritesBatch() {
 return <><div className="spark-write"><Chain nodes={[['0 · Already done?',<>The driver checks <code>pipeline_batches</code>: if batch N is there, it skips it.</>],['1 · HDFS first',<>Executors append Parquet in parallel, partitioned by <code>run_id</code> / <code>event_date</code>, adding <code>batch_id</code> and <code>ingested_at</code>.</>],['2 · Then one PostgreSQL transaction',<>The driver collects the batch (<code>toPandas</code>) and <code>COPY</code>s it into a temp table. <code>INSERT … ON CONFLICT DO NOTHING</code> into <code>order_lines</code> / <code>payments</code> / <code>session_events</code>; <code>sales_minute</code> adds the placed lines <code>RETURNING</code> reports as new; batch N goes into <code>pipeline_batches</code>; <code>COMMIT</code>.</>,'output']]}/><p>Invalid records take their own query: Parquet in <code>quarantine/</code> on HDFS, plus a count per reason in <code>invalid_counts</code>.</p></div><h2>Three layers against double counting</h2><div className="toolboxes three kafka-read"><section><h2>Batch</h2><p><code>pipeline_batches</code> skips a re-run batch that already committed.</p></section><section><h2>Event</h2><p>Primary key <code>(run_id, event_id)</code> with <code>ON CONFLICT DO NOTHING</code>: no event is stored twice.</p></section><section><h2>Totals</h2><p><code>sales_minute</code> adds only the rows that were really inserted.</p></section></div><div className="columns"><Code>{mergeSql}</Code><p className="takeaway">HDFS first, then one PostgreSQL transaction: the dashboard never sees half a batch, and replays never double the revenue.</p></div><Note>If the job dies after the Parquet write but before the PostgreSQL commit, the re-run writes the batch to HDFS again. HDFS can hold duplicates, so every batch reader dedups by event_id (read_clean_events), and make reconcile checks that both sides match. The PostgreSQL write goes through the driver (toPandas): fine for 5-second batches capped at 50,000 rows, but it does not scale out like the executor-side HDFS write. The SQL is abbreviated from MERGE_ORDER_LINES in spark-apps/common/pg.py; payments and session_events use the same ON CONFLICT DO NOTHING without a totals step.</Note></>
}
function SparkVsMapReduce() {
 return <><p className="lead">Both split the work across machines and move compute to the data. MapReduce writes to disk after every step; Spark keeps intermediate data in memory and plans the whole job.</p><Table className="pair spark-mapreduce" head={['','Hadoop MapReduce','Apache Spark']} rows={[['Intermediate data','− Written to disk between every map and reduce','+ Kept in memory; spills to disk only when needed'],['Multi-step jobs','− A chain of separate jobs, each re-reading HDFS','+ One DAG of stages, optimised as a whole (Catalyst)'],['Iterative work','− Every iteration is a full disk round trip','+ Caches the data set across iterations (MLlib, FP-Growth)'],['Programming model','− Java map() and reduce() functions','+ DataFrames, SQL, Python, Scala, R'],['Streaming','− Batch only','+ Structured Streaming on the same engine'],['Fault tolerance','± Re-runs failed tasks from outputs on disk','± Recomputes lost partitions from lineage; checkpoints for streams'],['Memory needs','+ Runs in little RAM; very large, simple batch jobs','− Needs enough executor memory, or it spills and slows down']].map(([aspect,...cells])=>[aspect,...cells.map(marked)])}/><p><strong>In this project</strong>, one Spark engine runs the 5-second streaming job, the Spark SQL reports (<code>make sql</code>) and FP-Growth (<code>make rules</code>). MapReduce would need three different tools, and could not stream at all.</p><p className="takeaway">Same idea, different engine: Spark trades RAM for far fewer disk round trips, which is what interactive SQL, machine learning and streaming need.</p><Note>Hadoop MapReduce writes map output to local disk and reduce output to HDFS, so a multi-stage pipeline pays disk and network I/O at every stage. Spark’s RDD paper (Zaharia et al., NSDI 2012) introduced in-memory, lineage-based fault tolerance; DataFrames and the Catalyst optimizer came later. MapReduce still ships with Hadoop and suits very large, simple, memory-light batch jobs, but most new batch work runs on Spark. Avoid quoting the old “up to 100× faster” figure: the speed-up depends on the workload.</Note></>
}
function Consumption() {
 return <><p className="lead">The pipeline pays off where people and systems use the curated data.</p><div className="toolboxes"><section className="highlight"><h2>BI and dashboards</h2><p>Streamlit + Plotly reading PostgreSQL, refreshed every 10 s: KPI cards, top 10 by units and by revenue, trend, category share, funnel. <strong>Our demo.</strong></p><p>In industry: Power BI, Tableau, Looker, Superset, Metabase.</p></section><section><h2>Analytics and reporting</h2><p>Descriptive (what happened) and diagnostic (why) questions; recurring reports.</p><p><code>make report</code> writes KPIs as CSV and JSON, checked against the generator’s ground truth; <code>make reconcile</code> recomputes them from HDFS.</p></section><section><h2>Cross-sell: bought together</h2><p>FP-Growth (Spark MLlib) mines baskets of placed orders with at least 2 products.</p><p>“Orders with a badminton racket often contain shuttlecocks”: support, confidence, lift in the Bought together tab.</p></section><section><h2>Machine learning and AI</h2><p>Lakes supply training data (silver, gold); streams supply real-time features. Increasingly feeds LLM/RAG apps.</p><p>Demand forecasting per product from months of <code>sales_minute</code>, to plan stock before the next promotion.</p></section></div><Note>The racket and shuttlecock pair is one of the 7 co-purchase pairs planted by the generator (README demo script: lift about 14). Demand forecasting is an idea, not part of this project.</Note></>
}

// ---------- Part 7: End-to-end demo ----------
function SalesQuestions() {
 return <><p className="lead">A shop wants to know what sells, what earns, and where shoppers drop off, while a promotion is still running.</p><div className="tool-tags status-classes"><span>Most units sold?</span><span>Most revenue? (not the same list)</span><span>Revenue and orders over time</span><span>Share by category</span><span>Funnel drop-off</span><span>Bought together</span></div><div className="columns"><Table className="pair" head={['Metric','Definition']} rows={[['Valid order',<>An <code>order</code> with status <code>placed</code>; cancelled orders are excluded</>],['Gross revenue','Σ quantity × unit_price over valid order lines'],['Net revenue','Gross − discount: the dashboard default'],['AOV','Net revenue ÷ number of valid orders'],['Funnel','Counts sessions, strictly: view → cart → checkout → paid; a session counts only if it passed every earlier step']]}/><div><h2>Checked by hand (test E1)</h2><Table head={['Order','Lines','Status']} rows={[['O1','A 2 × 100,000 + B 1 × 50,000','placed'],['O2','A 1 × 100,000 + C 1 × 200,000','placed'],['O3','C 10 × 200,000','cancelled']]}/><p>A: 3 units, 300,000 · C: 1, 200,000 · B: 1, 50,000. Total 550,000, 2 valid orders, AOV 275,000. Count the cancelled O3 by mistake and C tops both lists.</p></div></div><Note>Definitions live once in spark-apps/common/metrics.py and are repeated in the dashboard’s SQL; make reconcile checks that both agree. Optional aside: the requirements document says C leads revenue in this example. It does not (A 300,000 vs C 200,000), which is exactly why the test computes it by hand.</Note></>
}
// Each step: [stage, role, what the data looks like here, explanation]
const demoSteps = [
 ['Generator', 'Data source', `{"event_id":"52c2a44b-…","run_id":"e2e1",
 "event_type":"ORDER","event_time":"2026-12-01 00:18:42.818",
 "session_id":"S-76e26e93-e62a","product_id":"  p023 ",
 "order_id":"O-f816ee8a-7cc2","quantity":"2","unit_price":"220000",
 "discount_amount":"0","payment_method":null,"status":"Placed",
 "sent_at":"2026-12-03T08:23:34.184Z"}`, 'The seeded generator simulates a shopping session. This order got the planted “dirty format” noise: upper-case type, padded product ID, numbers as strings.'],
 ['Kafka', 'Buffer & distribution', `topic:     ecommerce-events.e2e1
partition: 0
offset:    890
key:       "S-76e26e93-e62a"    (the session_id)
value:     {"event_id":"52c2a44b-…","event_type":"ORDER", …}`, 'Produced with acks=all and idempotence. The session_id key keeps the whole session in one partition, in order. Kept for 168 hours.'],
 ['Spark', 'Processing', `event_type   ORDER     → order
product_id   "  p023 " → P023 + Bình giữ nhiệt 500ml, Gia dụng
quantity     "2" → 2       unit_price "220000" → 220000.00
status       Placed    → placed       14 checks: all passed
net_revenue  2 × 220000.00 − 0.00 = 440000.00
window_start 2026-12-01 00:18:00      micro-batch 2`, 'Micro-batch 2 parses and normalizes the JSON, joins the catalog, validates, computes revenue, and drops duplicate event_ids within the 10-minute watermark.'],
 ['Storage', 'HDFS + PostgreSQL', `HDFS  …/clean/events/run_id=e2e1/event_date=2026-12-01/
PG    order_lines: P023 · Bình giữ nhiệt 500ml · Gia dụng
      quantity 2 · unit_price 220000.00 · discount 0.00
      gross 440000.00 · net 440000.00 · placed · batch_id 2
      sales_minute (00:18, P023): units +2, net +440000`, 'One foreachBatch appends Parquet to HDFS, then one PostgreSQL transaction inserts order_lines with ON CONFLICT DO NOTHING and adds only the new rows to sales_minute.'],
 ['Dashboard', 'Consumption', `Overview tab, refreshed every 10 s
  Top 10 by units / by net revenue:  P023  +2 units, +440,000
  Revenue trend:   the 00:18 minute grows by 440,000
  Category share:  Gia dụng +440,000
Technical tab: latency sent_at → committed, p50 7.6 s`, 'Streamlit reads PostgreSQL. Within seconds, this one order shows up in the top-product charts, the revenue trend, and the category share.'],
]
function DemoStepper() {
 const [step,setStep]=useState(0)
 const [stage,role,data,text]=demoSteps[step]
 return <><p className="lead">Follow one order event, 2 thermos bottles (P023), through every stage. Click a stage or step through.</p><div className="pipeline chain demo-chain">{demoSteps.map(([name,r],i)=><React.Fragment key={name}>{i>0&&<span className="connector">→</span>}<button className={`node${i===1?' teal':i===2?' model':i===4?' output':''}${i===step?' active':''}`} aria-pressed={i===step} onClick={()=>setStep(i)}><strong><Icon name={name}/>{name}</strong><div>{r}</div></button></React.Fragment>)}</div><div className="demo-step" key={step}><div><div className="replay-heading"><strong>{stage}: {role}</strong><span>{step+1} / {demoSteps.length}</span></div><Code>{data}</Code></div><div><p className="demo-text">{text}</p><div className="controls"><button disabled={step===0} onClick={()=>setStep(step-1)}>← Previous stage</button><button disabled={step===demoSteps.length-1} onClick={()=>setStep(step+1)}>Next stage →</button></div></div></div><Note>Everything here is real, from run e2e1: the raw event, topic, partition 0 and offset 890 (stored by Spark as kafka_partition and kafka_offset in the clean Parquet), the PostgreSQL row, and micro-batch 2. The dashboard step shows what this one row adds; the latency is the run’s p50, not this event’s own. Demo talking point: stop the Spark job, restart it on the same checkpoint, and show that totals do not change.</Note></>
}
const scenarioJson = `{"sessions_per_minute": 30,
 "phases": [
  {"name": "normal", "start_min": 0,   "end_min": 90, …},
  {"name": "promo",  "start_min": 90,  "end_min": 150,
   "traffic_mult": 2.5, "conversion_mult": 1.3,
   "discount_rate": 0.2},
  {"name": "normal", "start_min": 150, "end_min": 240, …}],
 "funnel": {"p_add_to_cart": 0.30, "p_checkout": 0.55,
            "p_order": 0.75, "p_payment_success": 0.90, …},
 "noise": {"p_duplicate": 0.02, "p_late": 0.02,
           "late_minutes": [2, 25], "p_malformed": 0.005,
           "p_dirty_format": 0.03}}`
const producerCode = `class KafkaSink:
    def __init__(self, bootstrap, topic, partitions):
        ensure_topic(bootstrap, topic, partitions)   # 3
        self.p = Producer({"bootstrap.servers": bootstrap,
                           "linger.ms": 20, "batch.num.messages": 2000,
                           "acks": "all", "enable.idempotence": True})
    def send(self, key, value):   # key = session_id, value = JSON
        while True:
            try:
                self.p.produce(self.topic, value=value, key=key, …)
                break
            except BufferError:   # local queue full: wait
                self.p.poll(0.05)
        self.p.poll(0)`
function DemoIngestion() {
 return <><div className="columns"><div><h2>1. Scenario: one shortened shopping day <span className="tag">abbreviated</span></h2><Code>{scenarioJson}</Code></div><div><h2>2. KafkaSink: produce straight to Kafka <span className="tag">abbreviated</span></h2><Code>{producerCode}</Code></div></div><p className="takeaway">No agent in between: the generator is itself a Kafka producer. Run e2e1 sent 63,706 events with 0 delivery failures.</p><Note>From generator/scenarios/default.json and generator/ecom_generator.py. Seed 42 by default; the same seed, scenario and start time produce the same events, event_id included, and the generator saves the ground truth in a manifest per run. 60 products in 6 categories, 7 planted co-purchase pairs. acks=all plus idempotence stops the producer from losing or duplicating records on retries; the 2% duplicates are deliberate noise, sent as separate records.</Note></>
}
const sparkCode = `kafka = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:9092")
         .option("subscribe", topic)      # ecommerce-events.e2e1
         .option("startingOffsets", "earliest")
         .option("maxOffsetsPerTrigger", 50000)
         .load())
# prepare = add_measures(validate(enrich(parse_and_normalize(raw), products)))
prepared = prepare(from_kafka(kafka), products, expected_run_id=run_id)

clean = (valid_events(prepared)
         .withWatermark("event_time", "10 minutes")
         .dropDuplicatesWithinWatermark(["run_id", "event_id"]))
invalid = invalid_events(prepared, run_id)

def clean_sink(df, batch_id):
    if pg.batch_done(run_id, "clean", batch_id):
        return                              # replayed batch: skip
    (df.write.mode("append").partitionBy("run_id", "event_date")
       .parquet("hdfs://namenode:9000/data/ecommerce/clean/events"))
    pg.merge_clean_batch(run_id, "clean", batch_id, df.toPandas(), …)

(clean.writeStream.queryName("clean").foreachBatch(clean_sink)
    .option("checkpointLocation",
            "hdfs://namenode:9000/checkpoints/ecommerce/e2e1/clean")
    .trigger(processingTime="5 seconds").start())
# query "invalid": same pattern → HDFS quarantine + invalid_counts`
function DemoSpark() {
 return <div className="code-explain"><Code>{sparkCode}</Code><div><section><h2>Read Kafka</h2><p>Rows have <code>key</code>, <code>value</code> (binary), <code>topic</code>, <code>partition</code>, <code>offset</code>, <code>timestamp</code>. Keep <code>value</code> as <code>raw_value</code>, parse every field as a string, then cast.</p></section><section><h2>Watermark 10 minutes + dedup</h2><p>Events older than the latest event_time minus 10 minutes are dropped (179 in run e2e1); repeated event_ids within it are dropped (1,240).</p></section><section><h2>Idempotent foreachBatch sink</h2><p>One PostgreSQL transaction: <code>INSERT … ON CONFLICT DO NOTHING RETURNING</code> feeds the <code>sales_minute</code> upsert; a <code>pipeline_batches</code> marker skips a replayed batch.</p></section><section><h2>Restart safely</h2><p>Each query keeps its Kafka offsets in its own HDFS checkpoint. Restart + full replay left totals unchanged.</p></section></div><Note>Abbreviated from spark-apps/streaming/sales_streaming.py (argument parsing, progress listener, and catalog loading omitted; paths come from common/config.py). dropDuplicatesWithinWatermark needs Spark 3.5 or later. foreachBatch alone is at-least-once; the idempotent merge plus the batch marker keep PostgreSQL exact. A crash between the Parquet append and the PostgreSQL commit could repeat Parquet rows, so every batch read of HDFS dedupes by event_id. A StreamingQueryListener writes rows, lag (maxOffsetsBehindLatest), watermark and dropped duplicates to stream_progress.</Note></div>
}
function Architecture() {
 return <><Chain nodes={[['Data sources','Seeded generator: 60 products, sessions, noise'],['Ingestion','confluent-kafka producer → topic, 3 partitions','teal'],['Processing','Spark Structured Streaming, 5 s micro-batches','model'],['Storage','HDFS: clean Parquet, quarantine, checkpoints'],['Warehouse','PostgreSQL 16: serving tables'],['Consumption','Streamlit dashboard, 10 s refresh','output']]}/><Chain nodes={[['HDFS','Clean Parquet, read on demand'],['Spark batch','make report · rules · sql · reconcile · compact','model'],['Consumption','KPI reports, FP-Growth rules, 5/5 reconcile checks','output']]}/><div className="verbs"><p><strong>Ingestion decouples</strong>: Kafka absorbs the promo burst and allows replay.</p><p><strong>The lake preserves</strong> clean history, so batch jobs can recompute.</p><p><strong>Spark refines</strong> data in layers, batch and streaming.</p><p><strong>PostgreSQL serves</strong> the dashboard quickly.</p><p><strong>Consumers extract value.</strong></p></div><p className="takeaway">The streaming path feeds the dashboard within seconds; the batch path re-reads HDFS to report, mine rules, and check the stream.</p></>
}
function Results() {
 return <><Table className="pair" head={['','Check','Result']} rows={[['Delivery','Events produced to Kafka','63,706 sent, 0 delivery failures'],['Cleaning','Removed by Spark','1,240 duplicates, 302 invalid, 179 too late → 61,985 clean rows, exact'],['Accuracy','Valid orders vs ground truth','3,462 vs 3,465: the gap is the late drops'],['Latency','sent_at → committed in PostgreSQL','p50 7.6 s, p95 11.6 s'],['Consistency',<><code>make reconcile</code>: stream vs batch</>,'5 / 5 checks match'],['Recovery','Restart on the same checkpoint + full replay','Totals unchanged'],['Bought together','FP-Growth on placed baskets','All 7 planted pairs found, lift 7.7–14.6'],['Small files',<><code>make compact</code></>,'100 Parquet files → 1']]}/><p className="takeaway">Every number on the dashboard can be traced back to Kafka and checked against the generator’s ground truth.</p><Note>Run e2e1 at 500 events/s on the development machine. The reconcile checks compare sales_minute, totals, top 10 by units, top 10 by revenue, and event counts between PostgreSQL and a Spark batch over HDFS. FP-Growth settings: minSupport 0.005, minConfidence 0.05, baskets = distinct products per placed order with at least 2 products. Latency targets should be re-measured on the machine used for the live demo.</Note></>
}
function Production() {
 return <><Table className="pair" head={['','In the demo','In production']} rows={[['Serialization','JSON, readable on screen','Avro or Protobuf with a Schema Registry'],['Kafka','1 broker, Confluent 7.5 (Kafka 3.5) with ZooKeeper','At least 3 brokers on Kafka 4.x (KRaft), replication factor 3'],['Processing','Spark 3.5.6 standalone, 2 workers','Spark 4.x on Kubernetes or YARN'],['Storage','Plain Parquet on HDFS, 1 DataNode','Iceberg or Delta tables on object storage'],['Serving','PostgreSQL 16 behind the dashboard','A warehouse or OLAP store'],['Sources','Synthetic, seeded generator','Real clickstream, order-DB CDC, payment webhooks']]}/><h2>Show, don’t tell</h2><div className="tool-tags"><span>Open the Spark UI (4040, host port 26040)</span><span>Read the checkpoint offsets file on HDFS</span><span>Restart + replay: totals unchanged</span><span>make reconcile: 5 / 5 match</span></div><Note>Re-check release pages before the seminar: Kafka 4.4 and Spark 4.3.0 are reported as the latest lines as of late 2026. Code on these slides is abbreviated from the project, not complete. Structured Streaming’s exactly-once guarantee requires replayable sources and idempotent or transactional sinks. The Kafka connector must match the Spark and Scala versions (here spark-sql-kafka-0-10_2.12-3.5.6).</Note></>
}
function Ending() {
 return <><p className="lead">Which sales question would your team want answered in seconds instead of the next morning?</p><div className="course-sections"><section><h2>Collect without coupling</h2><p>Producers and Kafka decouple sources from processing, absorb bursts like a promotion, and allow replay.</p></section><section><h2>Keep the raw data</h2><p>Bronze data lets processing be rerun; idempotent sinks make reruns safe.</p></section><section><h2>Refine toward value</h2><p>Spark cleans, dedupes and aggregates; dashboards, reports, and bought-together rules put the result to use.</p></section></div></>
}

const slides = [
 { title: 'From Raw Data to Value', component: Opening, hero: true, refs: [] },
 { title: 'Data & Ingestion', component: DataIngestionHero, hero: true, refs: [] },
 { title: 'One pipeline, one storyline', section: 'Data & Ingestion', tone: 'technique', component: Storyline, refs: ['kafkaUpgrade', 'spark4Changes'] },
 { title: 'Raw data: the single source of truth', section: 'Data & Ingestion', tone: 'technique', component: RawData, refs: ['medallionAnswers'] },
 { title: 'Structured, semi-structured, unstructured', section: 'Data & Ingestion', tone: 'technique', component: DataTypes, refs: ['spark40'] },
 { title: 'When data becomes big: the 5 V’s', section: 'Data & Ingestion', tone: 'technique', component: FiveVs, refs: ['bigDataDef', 'laney', 'fiveVs'] },
 { title: 'Push or pull?', section: 'Data & Ingestion', tone: 'technique', component: PushPull, refs: ['kafkaIntro', 'sparkKafka'] },
 { title: 'Batch or streaming ingestion?', section: 'Data & Ingestion', tone: 'technique', component: BatchStreamIngestion, refs: [] },
 { title: 'Event, message, record', section: 'Data & Ingestion', tone: 'technique', component: EventMessageRecord, refs: ['kafkaIntro'] },
 { title: 'JSON, Avro, or Protobuf?', section: 'Data & Ingestion', tone: 'technique', component: Serialization, refs: ['avro', 'protobuf', 'serialization'] },
 { title: 'Four ways to collect data', section: 'Data & Ingestion', tone: 'technique', component: CollectionMethods, refs: ['cdc'] },
 { title: 'Kafka & Storage', component: KafkaStorageHero, hero: true, refs: [] },
 { title: 'Why Kafka?', section: 'Kafka & Storage', tone: 'technique', component: WhyKafka, refs: ['kafkaIntro'] },
 { title: 'Inside Kafka: producers, partitions, readers', section: 'Kafka & Storage', tone: 'technique', component: KafkaArchitecture, refs: ['kafkaIntro', 'kafkaUpgrade', 'kraft', 'sparkKafka'] },
 { title: 'Key, offset, retention', section: 'Kafka & Storage', tone: 'technique', component: KeyOffsetRetention, refs: ['kafkaIntro', 'offsets', 'kafkaRetention'] },
 { title: 'Reading does not delete', section: 'Kafka & Storage', tone: 'technique', component: DeleteOnRead, refs: ['kafkaIntro', 'retentionPolicy'] },
 { title: 'Database, warehouse, lake, lakehouse', section: 'Kafka & Storage', tone: 'technique', component: StorageCompare, refs: ['lakeVsWarehouse', 'lakehouse', 'convergence'] },
 { title: 'A lake is not a big database', section: 'Kafka & Storage', tone: 'technique', component: LakeVsDatabase, refs: ['lakeVsWarehouse', 'schemaOnRead'] },
 { title: 'Bronze, silver, gold', section: 'Kafka & Storage', tone: 'technique', component: Medallion, refs: ['medallion'] },
 { title: 'Keep the raw data', section: 'Kafka & Storage', tone: 'practice', component: KeepRaw, refs: ['medallionAnswers', 'kafkaRetention'] },
 { title: 'HDFS or object storage?', section: 'Kafka & Storage', tone: 'technique', component: HdfsObjectStorage, refs: ['hdfs', 'minio'] },
 { title: 'HDFS vs object storage: trade-offs', section: 'Kafka & Storage', tone: 'technique', component: HdfsObjectStorageTradeoffs, refs: ['hdfs', 's3aCommitters', 's3Consistency'] },
 { title: 'Processing & Consumption', component: ProcessingHero, hero: true, refs: [] },
 { title: 'From raw to query-ready: ETL or ELT', section: 'Processing & Consumption', tone: 'technique', component: Refine, refs: [] },
 { title: 'Batch or stream processing?', section: 'Processing & Consumption', tone: 'technique', component: BatchStreamProcessing, refs: ['streamingGuide'] },
 { title: 'Apache Spark in one slide', section: 'Processing & Consumption', tone: 'technique', component: Spark, refs: ['sparkCluster', 'spark40', 'sparkNew'] },
 { title: 'What Spark does in our pipeline', section: 'Processing & Consumption', tone: 'technique', component: SparkRole, refs: ['sparkOverview', 'streamingGuide', 'sparkKafka'] },
 { title: 'How Spark reads from Kafka', section: 'Processing & Consumption', tone: 'technique', component: SparkReadsKafka, refs: ['sparkKafka', 'streamingGuide'] },
 { title: 'How each micro-batch is written', section: 'Processing & Consumption', tone: 'technique', component: SparkWritesBatch, refs: ['streamingGuide'] },
 { title: 'Why Spark, not MapReduce?', section: 'Processing & Consumption', tone: 'technique', component: SparkVsMapReduce, refs: ['mapreduceTutorial', 'rddPaper', 'sparkOverview'] },
 { title: 'Where the value shows up', section: 'Processing & Consumption', tone: 'practice', component: Consumption, refs: ['fpGrowth'] },
 { title: 'End-to-End Demo', component: DemoHero, hero: true, refs: [] },
 { title: 'What we analyse: e-commerce sales', section: 'End-to-End Demo', tone: 'practice', component: SalesQuestions, refs: [] },
 { title: 'Follow one order event', section: 'End-to-End Demo', tone: 'practice', component: DemoStepper, refs: [] },
 { title: 'Generate and produce the events', section: 'End-to-End Demo', tone: 'practice', component: DemoIngestion, refs: ['kafkaIntro'] },
 { title: 'Spark: clean, dedupe, write idempotently', section: 'End-to-End Demo', tone: 'practice', component: DemoSpark, refs: ['sparkKafka', 'streamingGuide'] },
 { title: 'The overall architecture', section: 'End-to-End Demo', tone: 'technique', component: Architecture, refs: [] },
 { title: 'Did it work? Run e2e1', section: 'End-to-End Demo', tone: 'practice', component: Results, refs: ['fpGrowth'] },
 { title: 'What production would change', section: 'End-to-End Demo', tone: 'practice', component: Production, refs: ['serialization', 'kraft', 'connectorVersions'] },
 { title: 'Questions?', component: Ending, refs: [] },
]
const flipSlides = new Set([EventMessageRecord,WhyKafka,DeleteOnRead,LakeVsDatabase,KeepRaw])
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
