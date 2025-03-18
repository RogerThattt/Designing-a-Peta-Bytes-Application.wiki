Welcome to the Designing-a-Peta-Bytes-Application wiki!

Parquet for solving order fallouts

⚙ Context: Why Order Fallouts Happen
Common reasons:

Data mismatches (address, product config)
Missing mandatory OSS fields
Incorrect pricing
Downstream provisioning failure (timeout / format)


🎯 ML Pipeline Goals in Databricks
✅ Predict fallouts before they hit OSS
✅ Classify fallout reasons
✅ Suggest automated corrections

[Parquet Layer Design.txt](https://github.com/user-attachments/files/19328521/Parquet.Layer.Design.txt)



📚 Parquet Use Case in ML Pipeline
Why Parquet?

Columnar format = efficient reads/writes
Perfect for feature store, historical learning
Compresses well (snappy) for massive telecom datasets


<html>
<body>
<!--StartFragment--><h2 data-start="1151" data-end="1195">📥 <strong data-start="1157" data-end="1195">Step 1: Ingest Orders into Parquet</strong></h2>
<pre class="!overflow-visible" data-start="1196" data-end="1538"><div class="contain-inline-size rounded-md border-[0.5px] border-token-border-medium relative bg-token-sidebar-surface-primary"><div class="flex items-center text-token-text-secondary px-4 py-2 text-xs font-sans justify-between h-9 bg-token-sidebar-surface-primary dark:bg-token-main-surface-secondary select-none rounded-t-[5px]">python</div><div class="sticky top-9"><div class="absolute bottom-0 right-0 flex h-9 items-center pr-2"><div class="flex items-center rounded bg-token-sidebar-surface-primary px-2 font-sans text-xs text-token-text-secondary dark:bg-token-main-surface-secondary"><span class="" data-state="closed"><button class="flex gap-1 items-center select-none py-1" aria-label="Copy"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" class="icon-sm"><path fill-rule="evenodd" clip-rule="evenodd" d="M7 5C7 3.34315 8.34315 2 10 2H19C20.6569 2 22 3.34315 22 5V14C22 15.6569 20.6569 17 19 17H17V19C17 20.6569 15.6569 22 14 22H5C3.34315 22 2 20.6569 2 19V10C2 8.34315 3.34315 7 5 7H7V5ZM9 7H14C15.6569 7 17 8.34315 17 10V15H19C19.5523 15 20 14.5523 20 14V5C20 4.44772 19.5523 4 19 4H10C9.44772 4 9 4.44772 9 5V7ZM5 9C4.44772 9 4 9.44772 4 10V19C4 19.5523 4.44772 20 5 20H14C14.5523 20 15 19.5523 15 19V10C15 9.44772 14.5523 9 14 9H5Z" fill="currentColor"></path></svg>Copy code</button></span></div></div></div><div class="overflow-y-auto p-4" dir="ltr"><code class="!whitespace-pre language-python"><span><span><span class="hljs-keyword">from</span></span><span> pyspark.sql </span><span><span class="hljs-keyword">import</span></span><span> SparkSession

spark = SparkSession.builder.appName(</span><span><span class="hljs-string">"OrderFalloutPipeline"</span></span><span>).getOrCreate()
orders_df = spark.read.</span><span><span class="hljs-built_in">format</span></span><span>(</span><span><span class="hljs-string">"json"</span></span><span>).load(</span><span><span class="hljs-string">"/mnt/salesforce/orders/2025/03/*.json"</span></span><span>)

</span><span><span class="hljs-comment"># Write to Parquet partitioned by date</span></span><span>
orders_df.write.partitionBy(</span><span><span class="hljs-string">"order_date"</span></span><span>).parquet(</span><span><span class="hljs-string">"/mnt/databricks/bronze/orders_parquet/"</span></span><span>)
</span></span></code></div></div></pre>
<hr data-start="1540" data-end="1543">
<h2 data-start="1545" data-end="1617">⚙ <strong data-start="1550" data-end="1617">Step 2: Feature Engineering - Joining Historical OSS &amp; CRM Data</strong></h2>
<pre class="!overflow-visible" data-start="1618" data-end="2006"><div class="contain-inline-size rounded-md border-[0.5px] border-token-border-medium relative bg-token-sidebar-surface-primary"><div class="flex items-center text-token-text-secondary px-4 py-2 text-xs font-sans justify-between h-9 bg-token-sidebar-surface-primary dark:bg-token-main-surface-secondary select-none rounded-t-[5px]">python</div><div class="sticky top-9"><div class="absolute bottom-0 right-0 flex h-9 items-center pr-2"><div class="flex items-center rounded bg-token-sidebar-surface-primary px-2 font-sans text-xs text-token-text-secondary dark:bg-token-main-surface-secondary"><span class="" data-state="closed"><button class="flex gap-1 items-center select-none py-1" aria-label="Copy"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" class="icon-sm"><path fill-rule="evenodd" clip-rule="evenodd" d="M7 5C7 3.34315 8.34315 2 10 2H19C20.6569 2 22 3.34315 22 5V14C22 15.6569 20.6569 17 19 17H17V19C17 20.6569 15.6569 22 14 22H5C3.34315 22 2 20.6569 2 19V10C2 8.34315 3.34315 7 5 7H7V5ZM9 7H14C15.6569 7 17 8.34315 17 10V15H19C19.5523 15 20 14.5523 20 14V5C20 4.44772 19.5523 4 19 4H10C9.44772 4 9 4.44772 9 5V7ZM5 9C4.44772 9 4 9.44772 4 10V19C4 19.5523 4.44772 20 5 20H14C14.5523 20 15 19.5523 15 19V10C15 9.44772 14.5523 9 14 9H5Z" fill="currentColor"></path></svg>Copy code</button></span></div></div></div><div class="overflow-y-auto p-4" dir="ltr"><code class="!whitespace-pre language-python"><span><span><span class="hljs-comment"># Read Parquet for fast, columnar operations</span></span><span>
orders = spark.read.parquet(</span><span><span class="hljs-string">"/mnt/databricks/bronze/orders_parquet/"</span></span><span>)
oss = spark.read.parquet(</span><span><span class="hljs-string">"/mnt/databricks/bronze/oss_inventory.parquet"</span></span><span>)

</span><span><span class="hljs-comment"># Join for richer features</span></span><span>
features = orders.join(oss, on=</span><span><span class="hljs-string">"circuit_id"</span></span><span>, how=</span><span><span class="hljs-string">"left"</span></span><span>) \
                 .withColumn(</span><span><span class="hljs-string">"product_mismatch"</span></span><span>, (orders.product_id != oss.product_id).cast(</span><span><span class="hljs-string">"int"</span></span><span>))
</span></span></code></div></div></pre>
<h3 data-start="2008" data-end="2029">Typical Features:</h3>
<p data-start="2030" data-end="2173">✅ Address match score<br data-start="2051" data-end="2054">
✅ Product-OSS mismatch<br data-start="2076" data-end="2079">
✅ Number of change requests on same order<br data-start="2120" data-end="2123">
✅ Historical fallout probability per region/site</p>
<hr data-start="2175" data-end="2178">
<h2 data-start="2180" data-end="2230">🤖 <strong data-start="2186" data-end="2230">Step 3: ML Model - Classify Fallout Risk</strong></h2>
<pre class="!overflow-visible" data-start="2231" data-end="2750"><div class="contain-inline-size rounded-md border-[0.5px] border-token-border-medium relative bg-token-sidebar-surface-primary"><div class="flex items-center text-token-text-secondary px-4 py-2 text-xs font-sans justify-between h-9 bg-token-sidebar-surface-primary dark:bg-token-main-surface-secondary select-none rounded-t-[5px]">python</div><div class="sticky top-9"><div class="absolute bottom-0 right-0 flex h-9 items-center pr-2"><div class="flex items-center rounded bg-token-sidebar-surface-primary px-2 font-sans text-xs text-token-text-secondary dark:bg-token-main-surface-secondary"><span class="" data-state="closed"><button class="flex gap-1 items-center select-none py-1" aria-label="Copy"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" class="icon-sm"><path fill-rule="evenodd" clip-rule="evenodd" d="M7 5C7 3.34315 8.34315 2 10 2H19C20.6569 2 22 3.34315 22 5V14C22 15.6569 20.6569 17 19 17H17V19C17 20.6569 15.6569 22 14 22H5C3.34315 22 2 20.6569 2 19V10C2 8.34315 3.34315 7 5 7H7V5ZM9 7H14C15.6569 7 17 8.34315 17 10V15H19C19.5523 15 20 14.5523 20 14V5C20 4.44772 19.5523 4 19 4H10C9.44772 4 9 4.44772 9 5V7ZM5 9C4.44772 9 4 9.44772 4 10V19C4 19.5523 4.44772 20 5 20H14C14.5523 20 15 19.5523 15 19V10C15 9.44772 14.5523 9 14 9H5Z" fill="currentColor"></path></svg>Copy code</button></span></div></div></div><div class="overflow-y-auto p-4" dir="ltr"><code class="!whitespace-pre language-python"><span><span><span class="hljs-keyword">from</span></span><span> pyspark.ml.feature </span><span><span class="hljs-keyword">import</span></span><span> VectorAssembler
</span><span><span class="hljs-keyword">from</span></span><span> pyspark.ml.classification </span><span><span class="hljs-keyword">import</span></span><span> RandomForestClassifier

</span><span><span class="hljs-comment"># Prepare features for ML</span></span><span>
assembler = VectorAssembler(inputCols=[</span><span><span class="hljs-string">"product_mismatch"</span></span><span>, </span><span><span class="hljs-string">"address_match_score"</span></span><span>, </span><span><span class="hljs-string">"num_previous_fallouts"</span></span><span>], 
                            outputCol=</span><span><span class="hljs-string">"features"</span></span><span>)
dataset = assembler.transform(features).select(</span><span><span class="hljs-string">"features"</span></span><span>, </span><span><span class="hljs-string">"fallout_occurred"</span></span><span>)

</span><span><span class="hljs-comment"># Train Model</span></span><span>
rf = RandomForestClassifier(labelCol=</span><span><span class="hljs-string">"fallout_occurred"</span></span><span>, featuresCol=</span><span><span class="hljs-string">"features"</span></span><span>, numTrees=</span><span><span class="hljs-number">50</span></span><span>)
model = rf.fit(dataset)
</span></span></code></div></div></pre>
<hr data-start="2752" data-end="2755">
<h2 data-start="2757" data-end="2802">🔮 <strong data-start="2763" data-end="2802">Step 4: Predict New Incoming Orders</strong></h2>
<pre class="!overflow-visible" data-start="2803" data-end="3052"><div class="contain-inline-size rounded-md border-[0.5px] border-token-border-medium relative bg-token-sidebar-surface-primary"><div class="flex items-center text-token-text-secondary px-4 py-2 text-xs font-sans justify-between h-9 bg-token-sidebar-surface-primary dark:bg-token-main-surface-secondary select-none rounded-t-[5px]">python</div><div class="sticky top-9"><div class="absolute bottom-0 right-0 flex h-9 items-center pr-2"><div class="flex items-center rounded bg-token-sidebar-surface-primary px-2 font-sans text-xs text-token-text-secondary dark:bg-token-main-surface-secondary"><span class="" data-state="closed"><button class="flex gap-1 items-center select-none py-1" aria-label="Copy"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" class="icon-sm"><path fill-rule="evenodd" clip-rule="evenodd" d="M7 5C7 3.34315 8.34315 2 10 2H19C20.6569 2 22 3.34315 22 5V14C22 15.6569 20.6569 17 19 17H17V19C17 20.6569 15.6569 22 14 22H5C3.34315 22 2 20.6569 2 19V10C2 8.34315 3.34315 7 5 7H7V5ZM9 7H14C15.6569 7 17 8.34315 17 10V15H19C19.5523 15 20 14.5523 20 14V5C20 4.44772 19.5523 4 19 4H10C9.44772 4 9 4.44772 9 5V7ZM5 9C4.44772 9 4 9.44772 4 10V19C4 19.5523 4.44772 20 5 20H14C14.5523 20 15 19.5523 15 19V10C15 9.44772 14.5523 9 14 9H5Z" fill="currentColor"></path></svg>Copy code</button></span></div></div></div><div class="overflow-y-auto p-4" dir="ltr"><code class="!whitespace-pre language-python"><span><span>new_orders = spark.read.parquet(</span><span><span class="hljs-string">"/mnt/databricks/bronze/new_orders.parquet"</span></span><span>)
new_features = assembler.transform(new_orders)
predictions = model.transform(new_features)

predictions.select(</span><span><span class="hljs-string">"order_id"</span></span><span>, </span><span><span class="hljs-string">"prediction"</span></span><span>, </span><span><span class="hljs-string">"probability"</span></span><span>).show()
</span></span></code></div></div></pre>
<hr data-start="3054" data-end="3057">
<h2 data-start="3059" data-end="3133">✅ <strong data-start="3064" data-end="3133">Step 5: Act — Send High-Risk Orders for Auto-Fix or Manual Review</strong></h2>
<ul data-start="3134" data-end="3224">
<li data-start="3134" data-end="3172"><code data-start="3136" data-end="3172">prediction = 1 → High Fallout Risk</code></li>
<li data-start="3173" data-end="3224">Auto-fix or flag in Salesforce before hitting OSS</li>
</ul>
<pre class="!overflow-visible" data-start="3226" data-end="3370"><div class="contain-inline-size rounded-md border-[0.5px] border-token-border-medium relative bg-token-sidebar-surface-primary"><div class="flex items-center text-token-text-secondary px-4 py-2 text-xs font-sans justify-between h-9 bg-token-sidebar-surface-primary dark:bg-token-main-surface-secondary select-none rounded-t-[5px]">python</div><div class="sticky top-9"><div class="absolute bottom-0 right-0 flex h-9 items-center pr-2"><div class="flex items-center rounded bg-token-sidebar-surface-primary px-2 font-sans text-xs text-token-text-secondary dark:bg-token-main-surface-secondary"><span class="" data-state="closed"><button class="flex gap-1 items-center select-none py-1" aria-label="Copy"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" class="icon-sm"><path fill-rule="evenodd" clip-rule="evenodd" d="M7 5C7 3.34315 8.34315 2 10 2H19C20.6569 2 22 3.34315 22 5V14C22 15.6569 20.6569 17 19 17H17V19C17 20.6569 15.6569 22 14 22H5C3.34315 22 2 20.6569 2 19V10C2 8.34315 3.34315 7 5 7H7V5ZM9 7H14C15.6569 7 17 8.34315 17 10V15H19C19.5523 15 20 14.5523 20 14V5C20 4.44772 19.5523 4 19 4H10C9.44772 4 9 4.44772 9 5V7ZM5 9C4.44772 9 4 9.44772 4 10V19C4 19.5523 4.44772 20 5 20H14C14.5523 20 15 19.5523 15 19V10C15 9.44772 14.5523 9 14 9H5Z" fill="currentColor"></path></svg>Copy code</button></span></div></div></div><div class="overflow-y-auto p-4" dir="ltr"><code class="!whitespace-pre language-python"><span><span>high_risk = predictions.</span><span><span class="hljs-built_in">filter</span></span><span>(predictions.prediction == </span><span><span class="hljs-number">1</span></span><span>)
high_risk.write.</span><span><span class="hljs-built_in">format</span></span><span>(</span><span><span class="hljs-string">"delta"</span></span><span>).save(</span><span><span class="hljs-string">"/mnt/fallout_risks/2025/03/18/"</span></span><span>)
</span></span></code></div></div></pre>
<hr data-start="3372" data-end="3375">
<h2 data-start="3377" data-end="3404">🔥 <strong data-start="3383" data-end="3404">Pipeline Benefits</strong></h2>
<div class="overflow-x-auto contain-inline-size">
Benefit | Why Parquet/Databricks ML?
-- | --
Speed | Parquet allows scanning only relevant columns
Scale | Handles petabytes from Salesforce / OSS / legacy systems
Explainability | Feature importance from RF explains why fallouts happen
Auto-Fix Ready | Predict and fix common data issues before OSS interaction
Historical Learning | Parquet keeps years of data for periodic model retraining

</div>
<!--EndFragment-->
</body>
</html>

<html>
<body>
<!--StartFragment--><h2 data-start="74" data-end="112">✅ <strong data-start="79" data-end="112">When Does Parquet Make Sense?</strong></h2>
<p data-start="113" data-end="139"><strong data-start="113" data-end="139">Parquet is ideal when:</strong></p>
<div class="overflow-x-auto contain-inline-size">
Criteria | Details | Example
-- | -- | --
Data Volume | Tens of GB to Petabytes | > 50 GB or millions of rows growing daily
Read-Heavy Workloads | Frequent analytics, ML pipelines, queries on subsets of columns | Feature engineering, model scoring
Columnar Access Patterns | You rarely need to read every column | Predicting fallout only needs 10 out of 100 columns
Compressibility | Repeated patterns in data (strings, numerics) | Repeated "product_id", "region" fields
Batch / Streaming Ingestion | Continuous appending of data, partitioning by time | Orders partitioned by day/month

</div>
<hr data-start="1783" data-end="1786">
<h2 data-start="1788" data-end="1824">🛠 <strong data-start="1794" data-end="1824">Databricks ML/ETL Specific</strong></h2>
<ul data-start="1825" data-end="2035">
<li data-start="1825" data-end="1889"><strong data-start="1827" data-end="1845">Model training</strong> over millions of orders = ideal for Parquet</li>
<li data-start="1890" data-end="1962"><strong data-start="1892" data-end="1924">Incremental model retraining</strong> using partitions (e.g., last 30 days)</li>
<li data-start="1963" data-end="2035"><strong data-start="1965" data-end="1989">Streaming to Parquet</strong> as a sink = supports both real-time and batch</li>
</ul>
<hr data-start="2037" data-end="2040">
<h2 data-start="2042" data-end="2063">🎯 <strong data-start="2048" data-end="2063">Bottom Line</strong></h2>
<blockquote data-start="2064" data-end="2211">
<p data-start="2066" data-end="2211"><strong data-start="2066" data-end="2113">Parquet makes absolute sense when handling:</strong>
✅ 50GB+ of data<br data-start="2129" data-end="2132">
✅ 1M+ records<br data-start="2145" data-end="2148">
✅ Column-heavy datasets<br data-start="2171" data-end="2174">
✅ Predictive ML/Analytics workloads</p>
</blockquote>
<p data-start="2213" data-end="2390">At <strong data-start="2216" data-end="2234">petabyte scale</strong>, <strong data-start="2236" data-end="2261">Delta Lake on Parquet</strong> is industry-standard for Telco, Finance, IoT — Parquet’s compression and I/O efficiency is what keeps Databricks fast and cheap.</p><!--EndFragment-->
</body>
</html>
