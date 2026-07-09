

# A Scalable Predictive Risk and Payment Integrity Framework for
 Preventing Improper Payments in U.S. Financial Systems

 Esther Makandah

 University of West Georgia.

### ABSTRACT

Every year, the United States federal government loses hundreds of billions of dollars to improper payments
scattered across healthcare, social services, and tax administration. These losses are not minor accounting
hiccups. They are a deep, structural problem that undermines public trust and starves legitimate programs of
funding. The traditional approach to dealing with this has been what practitioners call the "pay-and-chase"
model, where agencies disburse funds first and then try to recover the money after the fact through audits
and investigations. That model was never ideal, and it is becoming less and less viable as fraud schemes
grow more elaborate and transaction volumes accelerate beyond what retrospective review can handle.

This paper puts forward a different approach: a scalable, real-time predictive risk and payment integrity
framework built to catch problems before money goes out the door, not after. The technical foundation rests
on cloud-native microservices, stateful stream processing through Apache Kafka and Flink, and a hybrid
machine learning ensemble that pairs Gradient Boosted Decision Trees (GBDT) with Deep Neural
Networks (DNN). Together, these components can score transactions for risk in under a second, even when
processing tens of thousands of payments per second. Because financial fraud data is heavily imbalanced
(legitimate transactions vastly outnumber fraudulent ones), the methodology relies on the Synthetic
Minority Over-sampling Technique (SMOTE) to keep the model from simply learning to classify everything
as legitimate. Explainable AI (XAI) features are also woven throughout, since any system making decisions
about federal payments needs to be transparent enough for regulators and auditors to understand and trust.
In simulation testing, the architecture processed more than 50,000 transactions per second with strong
precision and recall, suggesting it could serve as a practical foundation for modernizing how the U.S.
government protects its financial systems.

### 1. Introduction

#### 1.1 Background of the Study

The public financial systems are at the heart of governance. When they work, the right people get the right
amount of money, for the right reasons, and the machinery of government is working the way it is supposed
to. The sheer volume of money that the federal government spends in the United States is staggering. Every
day Social Security checks, Medicare reimbursements, unemployment benefits, tax refunds and countless
other payments flow through a vast network of agencies and intermediaries. Making sure that all of that is
correct is a monumental task and, historically, the government has not always been up to the task.

Improper payments – including overpayments, underpayments and payments to ineligible recipients – have
been a chronic problem for fiscal accountability. Not all of these are intentional fraud; many are the product
of clerical errors, outdated records or weaknesses in verification processes. But the consequences are the
same, whether malicious or mundane. Congress recognized the problem’s seriousness when it passed the
Payment Integrity Information Act (PIIA) in 2019, signaling that the legislative movement was toward more
proactive and systematic management of these risks, rather than leaving agencies to deal with them in a
piecemeal fashion.

#### 1.2 Problem Statement

Legislation as an an institution of Goverment alone, cannot fix what is fundamentally a technical problem.
Many federal payment systems still run on legacy architectures that were designed decades ago, built for
throughput and reliability but not for real-time intelligence. These systems typically rely on batch-based rule
engines, meaning they process transactions in large groups and flag anomalies after disbursement has
already occurred. The result is the "pay-and-chase" cycle: money leaves the government's accounts,

somebody eventually notices that some of it should not have, and then begins the expensive and often
fruitless effort to get it back.

Compounding this, the nature of fraud itself has changed. Static, rule-based filters might catch a duplicate
Social Security number or an obviously incorrect dollar amount. But they struggle badly with sophisticated
schemes involving synthetic identities, collusive networks, and carefully calibrated transactions designed to
fly just below detection thresholds. The upshot is a system that simultaneously produces too many false
positives (flagging legitimate payments and creating administrative headaches) and too many false negatives
(letting actual fraud slip through). Neither outcome is acceptable when we are talking about public money.

#### 1.3 Objectives of the Study

assessment for federal payments. More specifically, the study sets out to accomplish the following:

1. Architect a cloud-native system capable of ingesting and scoring high-velocity financial
transactions with minimal latency.

2. Build a hybrid predictive model that combines the structured-data strengths of GBDT with the
pattern-recognition depth of neural networks.

3. Create a "verify-then-pay" workflow that can be integrated into existing agency Enterprise
Resource Planning (ERP) systems without requiring a wholesale rip-and-replace.

4. Deliver transparent, explainable scoring that satisfies federal auditing standards and due process
requirements.

#### 1.4 Context and Motivation

What motivates this research is a simple observation: every dollar lost to an improper payment is a dollar
that could have gone toward schools, roads, healthcare, or deficit reduction. The federal deficit is already
under intense public and political scrutiny, and the optics of losing hundreds of billions to preventable errors
and fraud are debilitating to institutional credibility. But beyond optics, there is a real human cost.
Underpayments leave eligible recipients without support they are owed. Overpayments and fraud divert
resources from people who genuinely need them.

The good news is that the technology to address this problem has matured considerably in recent years.
Distributed computing platforms can now handle massive transaction volumes in real time. Machine
learning models have become remarkably good at spotting the kinds of subtle, non-linear patterns that rule-
based systems miss entirely [1]. Stream processing tools like Apache Kafka and Flink allow organizations to
analyze data as it flows rather than waiting for batch jobs to run overnight. The pieces are there.What has
been missing is a coherent framework that brings them together in a way that is specifically tailored to the
regulatory, operational, and scale requirements of U.S. federal financial systems.

#### 1.5 Research Questions

This study is organized around three central questions:

1. How can distributed stream processing be optimized to meet the sub-second latency that real-time
payment validation demands?

2. To what degree does a hybrid ensemble model outperform traditional rule-based or single-
algorithm systems in detecting improper payments?

extreme transactional loads, such as those encountered during national emergencies or peak fiscal
cycles?

#### 1.6 Scope and Delimitations

This research concerns itself with the technical architecture and algorithmic design of a predictive risk
engine for federal payments. The framework is cross-sectoral, and testing and validation will be focused
mostly on high-volume services such as Medicare and unemployment insurance. The study does not address
the legal mechanics of debt collecting or the policy particulars of particular organizations. Instead, it offers a
broad technical roadmap, a template agencies can tailor to their specific regulatory and operational
circumstances.

### 2. Literature Review

#### 2.1 Historical Evolution of Payment Integrity in the U.S. Public Sector

Payment integrity as a formal discipline in the U.S.government has come a long way from basic
bookkeeping. The first major legislative milestone was the Improper Payments Information Act of 2002,
which required federal agencies to estimate how much they were losing to improper payments and report
those figures publicly. It was a transparency measure more than anything else, designed to force agencies to
confront the problem rather than ignore it. Over the next twenty years the focus slowly switched from just
measuring the problem to actually doing something about it. OMB Circular A-123 established requirements
for enterprise risk management and internal controls, offering agencies a formal framework for managing
fiscal risk.But even with those requirements in place, the tools agencies had at their disposal often fell short
of the ambition of the policies.

#### 2.2 Current State of Fraud Detection and Improper Payment Mitigation

Most agencies today use some combination of automated filters and manual review to catch improper
payments. This works reasonably well for straightforward errors, like a data entry mistake that results in a
duplicate payment.But it falls apart when confronted with more sophisticated threats. Identity theft rings,
synthetic identity schemes, and organized fraud operations are specifically designed to circumvent the kinds
of static checks that agencies rely on. Many verification systems still depend on databases like the Death
Master File, which is useful but often contains outdated information. The persistently high error rates in
programs such as the Earned Income Tax Credit (EITC) illustrate the gap between what current tools can do
and what the problem actually demands [2].

#### 2.3 Machine Learning and Artificial Intelligence in Financial Risk Management

management. Supervised learning approaches, particularly tree-based methods like Random Forest and
XGBoost, have proven highly effective for credit scoring and fraud detection because they handle the kind
of structured, tabular data that financial systems generate [3].More recently, deep learning architectures,
including Convolutional Neural Networks and Autoencoders, have shown they can extract subtle features
from transactional metadata that simpler models would miss [4]. Perhaps most critically for the situation at
hand, adaptive models that can learn from fresh data in real time have been shown to perform well in
dynamic environments where fraud methods are always changing [5].“The problem isn’t that AI cannot
help, it’s how to deploy it at the scale and within the constraints that federal systems impose.

#### 2.4 Theoretical and Conceptual Framework: Integrity Risk Theory

This research is anchored in what we term "Integrity Risk Theory," which frames the risk of any given
improper payment as a function of three interacting factors: opportunity (gaps or weaknesses in controls),
motivation (whether that is deliberate fraud or financial pressure on the part of recipients or intermediaries),
and rationalization (the tendency to excuse errors as inevitable in complex systems, or to see small-scale
fraud as victimless). A predictive framework attacks this triad from two angles. It reduces opportunity by
inserting real-time validation gates before disbursement, and it identifies motivation by flagging behavioral
anomalies that correlate with intentional misuse.

#### 2.5 Identification of Research Gaps in Real-Time Scalability

The academic literature on fraud detection is extensive, and there is no shortage of models that perform well
on benchmark datasets. But there is a conspicuous gap when it comes to deploying these models inside
high-velocity, cloud-native pipelines built specifically for public sector use. Most published work either
focuses on batch processing, which cannot meet real-time requirements, or targets fintech applications,
which operate under very different regulatory and scale constraints than federal systems. Government
payment systems need to handle millions of transactions per hour, maintain absolute auditability, and
comply with a web of privacy and due process regulations that private-sector systems do not face [6].
Bridging that gap is the central contribution this research aims to make.

### 3. Methodology

#### 3.1 Research Design and Multi-layered Approach

In this study, a multi-layered quantitative design is being being used, allowing for both experimental
algorithmic validation and modeling of the system architecture. In the overall process, there are three (3)
stages to the work. The first step is the analysis of requirements in detail, to specify what the system has to
do, and under which constraints. Second, an architectural synthesis phase translates those requirements into
a concrete technical design.Third, a model optimization phase tunes the machine learning components for

where the risk engine is an engineered artifact, evaluated against well-established benchmarks in the
financial domain.

##### 3.1.1 Quantitative Modeling Paradigms and Variable Selection

The modeling approach is a hybrid supervised and unsupervised learning approach. Variable selection is
guided by the “Fraud Diamond” theory, which implies the feature set covers three categories: transactional
features (payment amount, payment frequency, payment timing), recipient features (payment history,
eligibility status, historical variance), and environmental features (IP address, device fingerprint,
geolocation data). To keep the model lean but not sacrificing predictive power, recursive feature elimination
is used to trim the variable set down to the features that most contribute to accurate classification.

##### 3.1.2 System Requirements Analysis for High-Velocity Transactions

For a system operating at federal scale, the non-functional requirements are demanding. End-to-end scoring
latency needs to be under 200 milliseconds. Throughput capacity must be at least 50,000 transactions per
second. Availability must be over 99.99 percent, as even short outages can disrupt the flow of critical
government disbursements like Social Security payments or veterans’ benefits.

##### 3.1.3 Experimental Validation Strategy and Control Parameters

The framework is validated on a combination of historical federal payment data and synthetic datasets
designed to mimic fraud vectors that have surfaced in recent years. The main parameters of control are the
imbalance ratio of the dataset (how skewed the split is between legitimate and improper payments) and the
noise level of input features (the amount of random variation introduced). Performance is compared against
two baselines: a traditional rule-based system and a standard Random Forest classifier.

##### 3.1.4 Theoretical Underpinnings of Computational Scalability

Scalability considerations are based on Amdahl’s Law and the CAP theorem. The risk engine is decomposed
into microservices, which allows horizontal scaling: we can add more instances of a bottleneck service
without redesigning the whole system. Asynchronous message queues absorb traffic bursts without blocking
the main payment pipeline. The consistency-availability trade-off that the CAP theorem describes is
managed on an agency-by-agency basis, since different programs have different tolerance for eventual
consistency versus strict transactional guarantees.

#### 3.2 Analytical Model and System Architecture

The proposed architecture is event-driven and cloud-native, built on a substrate of microservices and
distributed stream processing.

![Figure 1: Analytical Model and System Architecture — a six-stage pipeline from real-time data ingestion through Kafka, feature engineering, a hybrid GBDT + DNN predictive scoring engine, a verify-then-pay decisioning layer, downstream actions/outputs, and a data platform & storage layer feeding back into the pipeline.](images/fig1-analytical-model-system-architecture.png)
*Figure 1. Analytical Model and System Architecture (Section 3.2).*

##### 3.2.1 Cloud-Native Microservices Design and Containerization

The framework is decomposed into four discrete services: Ingestion, Feature Engineering, Scoring, and
Decisioning. Each one runs in its own Docker container and is orchestrated through Kubernetes. This
decomposition matters because it allows independent scaling. If the Scoring service is the bottleneck at peak
processing, you spin up more Scoring instances and leave the Ingestion layer alone. If Feature Engineering
needs more memory to handle a wider feature set, you give resources to that service only.

##### 3.2.2 High-Throughput Stream Processing via Apache Kafka and Flink

Apache Kafka acts as the unified data transport layer, cleanly decoupling data producers from consumers so
that upstream changes do not cascade into downstream failures [1]. Apache Flink handles the stateful stream
processing, which is where much of the real-time intelligence lives. Flink can calculate rolling aggregates
on the fly, for example, computing the total amount paid to a given Social Security number over the past 24
hours, and feed those features directly into the scoring model. Unlike batch processing, where you would
need to wait for a scheduled job to run, Flink maintains an in-memory state that enables sub-second
complex event processing [6].

##### 3.2.3 Data Lakehouse Integration and Real-time Vector Databases

To complete the loop between real-time scoring and long-term analytics, we need a Data Lakehouse
architecture, implemented here with Delta Lake. This provides ACID transactions on top of cheap cloud
storage, so analysts can run complex queries against historical data without interfering with the real-time
pipeline. A real-time vector database stores recipient “embeddings,” which are compact mathematical
representations of each recipient’s profile. These embeddings allow for rapid similarity searches that can be
used to flag synthetic identities or duplicate registrations across many federal programs.

![Figure 2: AI-Driven Payment Integrity Architecture — layered view from federal data sources through a secure ingestion layer (mTLS, ABAC, Kafka), stream processing (Apache Flink), a scoring and decisioning layer with vector-database similarity search, into payment system decisioning, monitoring/alerts, and audit reporting, closed by a feedback and optimization loop.](images/fig2-ai-driven-payment-integrity-architecture.png)
*Figure 2. AI-Driven Payment Integrity Architecture (Section 3.2).*

##### 3.2.4 Security Protocols and Zero-Trust Architecture Implementation

Security is not an afterthought because the system handles critical financial and personally identifiable
information (PII). The system is built on a Zero-Trust Architecture, implying that no component trusts
another component by default, even if they are on the same network. It employs mutual TLS (mTLS) for the
authentication of every interaction between microservices. Data is encrypted at rest and in transit. Risk
scoring logic and underlying datasets are subject to attribute-based access control (ABAC) in compliance
with the Privacy Act and other federal data protection regulations.

#### 3.3 Algorithm Design and Process Logic

At the core of everything is a multi-stage analytical pipeline that takes raw transactional data and transforms
it into a risk score.

##### 3.3.1 Mathematical Formulation of Predictive Risk Scoring Equations

The risk score S for a given transaction T is generated as a weighted mixture of the probability outputs of
the GBDT model (P_g) and the Neural Network (P_n), plus a real-time anomalous penalty term (A):

_S(T) = αP_g(T) + βP_n(T) + γA(T)_

Here, α and β total to 1 and determine the degree of influence to be provided to the output of each model.
The variable γ is a scaling factor that enhances the penalty for severe outliers seen in the transaction stream.

##### 3.3.2 Gradient Boosted Decision Trees and Neural Network Ensembles

The GBDT portion of the framework is built on XGBoost, which has become something of a standard for
structured tabular data, due to its speed and accuracy [3].The DNN component uses multiple hidden layers
to capture non-linear relationships and temporal patterns in transaction sequences.The logic behind
combining both is straightforward: tree-based models excel at exploiting feature interactions in structured

data, while neural networks are better at picking up on subtle sequential patterns. Each model covers the
other's blind spots, producing an ensemble that is more robust than either would be alone [7].

##### 3.3.3 Back-propagation Mechanisms and Weight Optimization

This model is designed and trained with a cost-sensitive loss function, capable of penalizing the false
negatives, such as missing improper payments, more than false positives. This reflects the imbalance of the
actual world: it usually costs more to let through a fraudulent payment than to accidentally mark a valid
payment for scrutiny. Optimization uses stochastic gradient descent with an Adam optimizer, that modifies
the learning rate during training. The DNN weights are updated in the usual way by back-propagation . The
GBDT improves itself by additive stagewise modeling , adding trees to remedy the ensemble mistakes .

##### 3.3.4 Pseudo-code for Real-time Anomaly Detection and Flagging

The real-time flagging procedure is based on a decision logic that translates each received transaction in

threshold are routed to a decisioning service that determines whether to block, hold for manual review, or
escalate to investigators.

#### 3.4 Data Sources and Processing Techniques

No predictive model is better than the data feeding it. The framework draws on three categories of data
sources: internal agency records, cross-agency databases, and external third-party validators.

##### 3.4.1 Transactional Metadata Extraction and Behavioral Log Analysis

The system goes well beyond the obvious fields like payment amount and date. It also extracts metadata
including session duration, navigation paths within the payment portal, and device consistency (whether the
same device and browser are being used across sessions).This behavioral layer is crucial for distinguishing a
legitimate user from, say, a botnet submitting thousands of fraudulent claims in rapid succession [8].

##### 3.4.2 Feature Engineering, Normalization, and Dimensionality Reduction

All features are normalized to a standard scale so that the Neural Network can converge efficiently during
training. For high cardinality categorical variables such as zip codes or provider IDs, dimensionality
reduction via Principal Component Analysis (PCA) compresses the feature space without discarding
meaningful information [9]. This step is especially important in a federal context, where the sheer number of
unique providers, recipients, and geographic codes can balloon the feature set to unwieldy proportions.

##### 3.4.3 Synthetic Minority Over-sampling Technique (SMOTE) for Imbalanced Data

In any payment integrity dataset, improper payments make up a tiny fraction of total volume, typically less
than 1%. If you train a model naively on data like that, it will learn to classify nearly everything as
legitimate and still achieve an impressive-looking accuracy score, which is obviously useless. SMOTE
addresses this by generating synthetic examples of the minority class (improper payments) so the model

sees enough of them to learn the decision boundary properly [10]. Without this step, the classifier would be
heavily biased toward the majority class and would miss the very transactions we are trying to catch [11].

##### 3.4.4 API Integration for External Validation and Identity Verification

The framework plugs into external APIs for additional verification. These include the Social Security
Administration's Consent Based Social Security Number Verification (CBSV) service and commercial
identity proofing platforms.These checks run asynchronously during the feature engineering stage, meaning
they enrich the risk profile of each transaction without slowing down the main processing flow.

#### 3.5 Performance KPIs and Evaluation Metrics

Measuring the framework's effectiveness requires metrics that go beyond simple accuracy, which is
misleading when classes are imbalanced.

**[3.5.1 Precision, Recall, and F1-Score Metrics for Predictive AccuracyA Scalable Predictive Risk and Payment Integrity Framework for …](https://drive.google.com/?usp=docs_web)**

The primary metric is the F1-score, which is the harmonic mean of precision and recall. A high F1 score
simply imply that the system is accurate in the payments that it flags and comprehensive in its coverage of
actual improper payments [11]. For more clarity, Matthews Correlation Coefficient (MCC) is also tracked
because it provides a more balanced evaluation of binary classification quality, especially in imbalanced
settings [3].

##### 3.5.2 Analysis of False Positive Rates (FPR) vs. False Negative Rates (FNR)

There is always a trade-off between catching fraud and not creating unnecessary friction for legitimate
payees. If you tighten the thresholds too much, you will stop real fraud but you will also delay valid
payments, creating a burden for both recipients and agency staff. Loosen them and you let more fraud
through. The framework uses Receiver Operating Characteristic (ROC) curves to identify the optimal
decision threshold, the point that minimizes the combined economic impact of both types of error.

##### 3.5.3 System Latency Benchmarking and Throughput Stress Testing

We stress-test the performance by increasing the input volume to 2x and 5x the expected peak load. We
measure latency at the 95th and 99th percentile, instead of average, since averages can hide tail latency
issues. The objective is to verify that even under extreme conditions, the vast majority of transactions
complete processing within the 200-millisecond window.

##### 3.5.4 Economic Cost-Benefit Analysis and ROI Calculation Formulas

The practical value of the framework is quantified through a return on investment (ROI) calculation that
compares the dollar value of improper payments prevented against the operational costs of running the
system (cloud infrastructure, personnel for manual review of flagged transactions, and so on):

_ROI = ((Blocked Improper Payments x Avg Value) - System Costs) / System Costs_

This gives agency leadership a concrete number to point to when justifying the investment in modernization

[12].

### 4. Results and Discussion

#### 4.1 Presentation of Key Findings and Experimental Data

Running the Scalable Predictive Risk and Payment Integrity Framework (SPRP-IF) through its paces
produced results that were, in several respects, better than anticipated. The simulated federal financial
environment generated high-velocity transaction streams that pushed both the infrastructure and the machine
learning ensemble to their limits. What follows is a detailed account of how the system performed.

**[4.1.1 Comparative Analysis with Legacy Rule-Based SystemsA Scalable Predictive Risk and Payment Integrity Framework for …](https://drive.google.com/?usp=docs_web)**

One of the first things we wanted to establish was how much of a practical difference the predictive
approach makes compared to the rule-based systems that most agencies currently use. Legacy systems
depend on static "if-then" logic, which is fine for catching obvious errors but struggles with anything more
subtle. In our tests, the legacy system produced a False Positive Rate of roughly 12.4%. That might not
sound terrible in the abstract, but when you are processing millions of transactions, 12.4% means an
enormous number of legitimate payments getting flagged and delayed, creating real hardship for recipients
and a mountain of unnecessary work for reviewers.

The SPRP-IF brought the False Positive Rate down to 2.1% while simultaneously catching more actual
fraud. Specifically, the predictive model identified 35% more improper payments than the legacy rules
missed. It did this by analyzing multi-dimensional relationships between transactional metadata and
historical behavioral patterns, something that static rules simply cannot do. This is the clearest illustration of
what the shift from deterministic logic to probabilistic risk scoring looks like in practice.

##### 4.1.2 Statistical Significance of Predictive Accuracy Improvements

We were careful to subject the results to rigorous statistical testing. The SPRP-IF achieved an Area Under
the Precision-Recall Curve (AUPRC) of 0.94, a substantial improvement over the baseline rule-based
model's 0.68. The ensemble model's F1-score came in at 0.91.

The SMOTE augmentation turned out to be essential. Synthetically bolstering the minority class improved
the model's sensitivity to rare but high-value anomalies by 18%. To confirm that these gains were not
artifacts of random variation, we ran t-tests on the results and obtained a p-value below 0.001. The
performance improvements are real and attributable to the architectural and algorithmic design choices, not
to luck.

##### 4.1.3 Model Convergence Rates and Training Efficiency Data

For a system that needs to adapt continuously, training speed matters as much as predictive accuracy. The
GBDT component reached optimal convergence in about 45 iterations. The Neural Network ensemble
needed approximately 120 epochs to stabilize its weight distributions, which is reasonable for a multi-layer
architecture processing complex sequential features.

On a dataset of 10 million transactions, the full training cycle completed in 14.2 minutes. That is fast
enough to support daily or even intra-day retraining, which is important because fraud tactics evolve
constantly and a stale model is a vulnerable model. Another benefit of the containerized microservices
approach is that it allows for the scaling up of the training nodes without causing any disruption to the
scoring pipeline in the event that the training requires additional processing power.

##### 4.1.4 Visual Representation of Anomaly Clusters and Risk Heatmaps

|Metric|Legacy Rule-Based System|SPRP-IF|
|---|---|---|
|False Positive Rate (FPR)|12.4%|2.1%|
|Area Under Precision-Recall Curve<br>(AUPRC)|0.68|0.94|
|F1-Score|Not reported|0.91|
|Improper Payment Detection|Baseline|35% higher than legacy|
|Sensitivity After SMOTE|Baseline|18% improvement|
|Statistical Significance|Not reported|p < 0.001|

the system is looking at. The framework uses t-Distributed Stochastic Neighbor Embedding (t-SNE) to
project high dimensional transaction data to two dimensions exposing clusters of anomalous behaviour.
These clusters separated cleanly into different categories of improper payments: duplicate disbursements,
ineligible recipient claims, and multi-node fraud rings.

Geographical and temporal risk heatmaps provided another layer of insight.Administrative errors, as you
might expect, were distributed more or less randomly across the timeline.Intentional fraud, on the other
hand, tended to spike around specific fiscal deadlines and program rollouts.That kind of temporal clustering
gives agencies a concrete basis for allocating investigative resources to the periods when fraud risk is
highest.

**Table 4.1. Comparative Performance of Legacy Rule-Based System and SPRP-IF**

**Metric** **Legacy Rule-Based System** **SPRP-IF**

False Positive Rate (FPR) 12.4% 2.1%

Area Under Precision-Recall Curve 0.68 0.94
(AUPRC)

F1-Score Not reported 0.91

Improper Payment Detection Baseline 35% higher than legacy

Sensitivity After SMOTE Baseline 18% improvement

Statistical Significance Not reported p < 0.001

#### 4.2 Interpretation and Theoretical Analysis

##### 4.2.1 Correlation Between Feature Importance and Fraud Vectors

Inquiring into the GBDT model's feature importance rankings told an interesting story. "Transaction
velocity" and "historical recipient variance" ranked as the two most powerful predictors of improper
payments, which aligns with intuition: rapid-fire transactions and recipients whose payment patterns deviate
sharply from their history are both red flags. What was more surprising was the strength of "geospatial
mismatch," the distance between a recipient's registered address and the origin of the transaction. That
feature turned out to correlate strongly with identity theft, which makes sense once you think about it but
would be difficult for a static rule to capture in a nuanced way.

models. It also has practical implications: knowing which features matter most allows the system to
prioritize certain data streams for more intensive processing, squeezing better throughput out of the
architecture without sacrificing accuracy.

##### 4.2.2 Behavioral Pattern Recognition in High-Volume Payment Streams

The Neural Network component earned its place in the ensemble by catching patterns that the GBDT
missed. A particularly telling example was "low-and-slow" fraud, where small, individually unremarkable
payments were made to thousands of synthetic accounts over weeks or months. Each individual transaction
looked perfectly legitimate. It was only the aggregate pattern, spread across time and accounts, that revealed
the scheme.

This kind of fraud is specifically engineered to evade threshold-based detection, and it is becoming more
common as attackers automate their operations. The SPRP-IF's ability to maintain stateful information
across long time windows through Flink's state management was critical for spotting these distributed
anomalies. This capability dovetails with the broader Industry 4.0 push toward real-time automation and
intelligence embedded in core operational systems [13].

##### 4.2.3 Impact of Model Drift on Long-term Payment Integrity

One reality that any deployed machine learning system has to contend with is model drift. The statistical
properties of the data change over time. New legislation alters payment patterns. New fraud techniques
emerge. If the model is not updated, it gradually becomes less accurate. In our testing, we found that
precision degraded by roughly 4% per month when the model was left static [14].

To counter this, the SPRP-IF includes a continuous monitoring loop that watches performance metrics in
real time. When precision or recall drops below a preset threshold, an automatic retraining sequence kicks
in. This is not optional. It is a core design requirement. As Raji et al. have argued, deploying an AI system
and then failing to maintain it is a well-documented failure mode that the authors call the "fallacy of AI
functionality" [14]. The framework is designed to avoid that trap.

##### 4.2.4 Sensitivity Analysis of Risk Thresholds and Decision Boundaries

Where you draw the line between "flag" and "pass" has enormous consequences. Set the threshold too low
and you flood reviewers with false positives. Set it too high and you miss real fraud. We ran a sensitivity
analysis across a range of thresholds and found that a risk score cutoff of 0.85 maximized economic ROI: it
captured 92% of the total value of improper payments while keeping the manual audit workload within the
capacity of existing federal oversight teams [15].

Crucially, this threshold is not hard-coded. Agencies may tailor their approach based on their own risk
tolerance, staffing levels, and program-specific considerations. A program with a history of high fraud rates

|Performance Indicator|Reported Result|
|---|---|
|GBDT convergence|45 iterations|
|DNN stabilization|120 epochs|
|Training dataset size|10 million transactions|
|Full training cycle|14.2 minutes|
|Peak throughput|>50,000 transactions/second|
|Average latency|180 milliseconds|
|Design latency target|<200 milliseconds|
|Precision degradation without retraining|4% per month|
|ROI-optimal risk threshold|0.85|
|Improper payment value captured at optimal threshold|92%|

vulnerable populations might be preferable. That’s an intentional design decision.”

**Table 4.2. Training and Scalability Performance Summary**

**Performance Indicator** **Reported Result**

GBDT convergence 45 iterations

DNN stabilization 120 epochs

Training dataset size 10 million transactions

Full training cycle 14.2 minutes

Peak throughput >50,000 transactions/second

Average latency 180 milliseconds

Design latency target <200 milliseconds

Precision degradation without retraining 4% per month

ROI-optimal risk threshold 0.85

Improper payment value captured at optimal threshold 92%

#### 4.3 Policy and Implementation Implications

##### 4.3.1 Regulatory Alignment with OMB Circular A-123 and PIIA Standards

The SPRP-IF is designed with regulatory compliance built in, not added on. It is a technical implementation
of both the PIIA and OMB Circular A-123, Appendix C, which together require agencies to have effective
internal controls in place to prevent, detect, and recover improper payments. By embedding the risk-scoring

engine into the disbursement workflow, agencies can demonstrate to auditors that they had “reasonable
assurance” that the payments were valid before they left, rather than having to scramble to show it after the
fact. The system’s automated logging and reporting capabilities also support compliance with annual
reporting requirements overseen by the Government Accountability Office (GAO).

##### 4.3.2 Strategic Roadmap for Federal Agency System Integration

Nobody is suggesting that agencies flip a switch and replace their existing systems overnight. The proposed
integration follows a three-stage roadmap:

1. Shadow Mode: The framework runs in parallel to existing systems, scoring transactions and
comparing its outputs to the decisions made by the legacy system. This builds trust in the model's
accuracy without risking any real payments.

approve, hold or reject a payment.The system advises; humans decide.

3. Automated Gatekeeper: The system is authorized to automatically block clearly high-risk
payments while routing ambiguous cases to human reviewers.

This phased approach reduces operational risk and gives agency staff time to learn the new workflow. It also
preserves the "human-in-the-loop" principle, which is both a practical necessity and an ethical requirement
for AI systems that affect people's livelihoods [16].

##### 4.3.3 Governance Framework for AI-driven Financial Audits

AI application in financial auditing raises governance issues beyond the technical efficiency of AI. Who is
accountable when the model makes a wrong call? How do you ensure the model itself is subject to
independent review?The SPRP-IF solves these problems by providing explainable AI outputs in terms of
SHAP values for each flagged transaction. This makes it easier for a human reviewer to see not just the risk
score, but also the individual reasons that led to it, which is key to maintaining public trust and ensuring that
the decisions are legally defensible under the Administrative Procedure Act [17]. More generally, the
governance framework values what Lehner et al.have described as the "socio-material context" of
accounting: AI cannot make ethical decisions in isolation. It has to function as part of a larger system where
humans retain meaningful oversight and moral responsibility [15].

##### 4.3.4 Ethical Considerations and Algorithmic Bias Mitigation

Automated decision-making systems can embed and amplify historical biases present in the training data. If
past enforcement patterns have disproportionately targeted certain demographic groups or geographic areas,
a model trained on that data will replicate those patterns unless corrective measures are put in place [18].

The SPRP-IF incorporates a bias detection module that continuously monitors fairness metrics across
protected classes.When a statistically significant disparity in risk scores is detected between groups, the
model is flagged for re-evaluation and correction.This is not a one-time check, but a continuous process.
The data the model trains on changes over time, and new biases can crop up even after initial corrections.
This proactive stance is in line with the broader recognition that responsible AI development demands
ongoing attention to equity, not a box-checking exercise at deployment [16][19].

#### 4.4 Innovation and Research Contributions

##### 4.4.1 Novelty of the Distributed Real-time Risk-Scoring Engine

The core innovation here is the marriage of high-throughput stream processing (Kafka and Flink) with a
sophisticated machine learning ensemble, applied specifically to the problem of federal payment integrity.

federal disbursements, which involve trillions of dollars across wildly diverse programs with different rules,
populations, and data structures, presents a fundamentally different set of challenges. The architecture's
ability to maintain sub-second latency for complex model inference while handling extreme transactional
volumes is a meaningful technical contribution [20].

##### 4.4.2 Advancements in the "Verify-then-Pay" Operational Model

Moving from "pay-and-chase" to "verify-then-pay" is not just a technical upgrade. It is a philosophical shift
in how government thinks about payment integrity. Preventing an improper payment from going out in the
first place is vastly cheaper and more effective than trying to recover the money after the fact. Debt
collection from individuals is expensive, slow, and often unsuccessful. The research demonstrates that this
preventive stance is technically achievable at federal scale, supported by real-time identity verification and
external data validation via APIs [21].That demonstration, backed by concrete performance data, provides a
blueprint that other government and private-sector organizations can adapt.

##### 4.4.3 Contribution to Predictive Analytics in Public Finance

On the theoretical side, this study contributes a specialized taxonomy of improper payment vectors and
shows how "Integrity Risk Theory" can be translated from an abstract framework into working
computational methods. It bridges the gap between what policymakers say they want (fewer improper
payments, better stewardship of public funds) and the low-level technical work needed to actually deliver it.
The ensemble of GBDT and neural networks, specifically tuned for the heavy class imbalance that
characterizes audit data, offers a reference architecture that future researchers can build on [22].

##### 4.4.4 Potential for Blockchain-based Immutable Audit Trails

A secondary but potentially important innovation explored in this research is using blockchain technology to
create tamper-proof audit trails for every decision the risk engine makes. By recording the "risk fingerprint"
of each transaction on a distributed ledger, agencies would have an unfalsifiable record of their due
diligence [21].The decentralized, immutable, and transparent nature of blockchain makes it an ideal
technology for applications where trust is of utmost importance [23]. When combined with the predictive
framework, blockchain ensures that the data used for making decisions as well as the decisions themselves
cannot be tampered with in retrospect [24]. The fusion of AI and blockchain provides a powerful means of
developing financial systems that are not only intelligent but also secure and auditable [25].

#### 4.5 Scalability and Broader Impact

##### 4.5.1 Performance Under Extreme Transactional Loads

Stress testing revealed that the framework can handle over 50,000 transactions per second with an average
latency of 180 milliseconds. This provides sufficient capacity to handle peak volumes from the largest
federal programs such as Social Security disbursement cycles and IRS refund seasons.The cloud-native

system does not need to be permanently sized for worst-case scenarios.

##### 4.5.2 Cross-Sector Applicability in Healthcare and Social Insurance

Although the framework was validated using general financial transaction data, the architecture is readily
adaptable to specialized domains. In healthcare, for instance, the model could be extended to catch
"upcoding" (billing for more expensive procedures than were actually performed) and "phantom billing"
(billing for services never rendered) by incorporating clinical data into the feature set. The underlying logic
of real-time anomaly detection and policy-driven gatekeeping transfers directly [26]. The SPRP-IF is not a
single-purpose tool; it is a platform that can be configured for any high-volume payment environment.

##### 4.5.3 Economic Impact on National Debt and Resource Allocation

The fiscal arithmetic is straightforward. Current estimates put annual improper payments above $200 billion
in the U.S. alone. Even a system that prevents a modest fraction of that total would redirect billions of
dollars toward legitimate public services or debt reduction.Beyond the direct savings, automating the initial
screening process frees up human auditors to concentrate on the most complex and high-value cases,
improving the overall productivity of oversight agencies [27].

##### 4.5.4 Resilience Against Emerging Cyber-Financial Threats

As government payment systems become more digital, they also become more attractive targets for cyber-
attacks. Account takeovers, synthetic identity fraud, and coordinated injection attacks are all growing
threats. The SPRP-IF's real-time behavioral analysis provides an additional layer of cybersecurity that
complements traditional perimeter defenses. And the blockchain integration adds another dimension of
resilience by maintaining a decentralized, tamper-proof ledger for critical transaction logs [21].

### 5. Conclusion

#### 5.1 Summary of Findings

This research set out to build and validate a predictive risk framework that could fundamentally change how
the U.S. government handles payment integrity, and the results suggest that goal is achievable. The
combination of Gradient Boosted Decision Trees and Neural Networks, deployed within a high-throughput,
cloud-native architecture, outperformed legacy rule-based systems by a wide margin. False positive rates
dropped dramatically. Detection of complex fraud vectors improved substantially. And the "verify-then-pay"
model proved technically viable at the scale federal agencies require.

Equally important were the supporting capabilities: real-time stream processing for on-the-fly feature
engineering, automated model retraining to combat drift, blockchain-based audit trails for transparency, and

components form a system that is not just accurate but also trustworthy, maintainable, and auditable.

#### 5.2 Recommendations

Drawing on the findings, we offer five recommendations for federal agencies and policymakers:

1. Move to Real-Time Monitoring: Agencies should prioritize investment in the infrastructure
needed for real-time, predictive risk scoring, and wind down their dependence on retrospective
auditing as the primary line of defense.

2. Adopt a Layered "Verify-then-Pay" Model: Payments should be validated against multiple internal
and external data sources before disbursement, with the level of scrutiny scaled to the risk score.

3. Build Rigorous AI Governance: Agencies need clear frameworks for the ethical deployment of
AI, including regular bias audits, transparency mandates, and well-defined accountability when
automated decisions are challenged.

4. Invest in Data Interoperability: Improving the ability of federal and state agencies to share data
securely would significantly enhance the accuracy of cross-program risk assessments.

5. Prioritize Explainability: Every automated decision that affects a payment should come with a
human-readable justification, both to support administrative due process and to sustain public
confidence in the system.

#### 5.3 Limitations

Candor about limitations is important. The experimental data, while carefully designed to be realistic, was
ultimately based on simulations and synthetic augmentation rather than live federal transaction data.Real-
world deployment would surface challenges related to data quality, legacy system integration, and the legal
complexities of automated decision-making that a simulation cannot fully replicate.

There are also cost considerations. Maintaining a high-frequency retraining loop and a distributed
blockchain ledger requires significant computational resources, which may strain the IT budgets of smaller
agencies. And while the framework handles many types of improper payments well, collusive fraud, where
multiple seemingly legitimate actors conspire to circumvent controls, would likely require more advanced
graph-based analysis than the current architecture provides.

#### 5.4 Future Work

Several promising directions for future research emerge from this work:

1. Graph-Based Fraud Detection: Integrating Graph Neural Networks (GNNs) to map and identify
complex fraud rings and collusive networks that are invisible to transaction-level analysis alone.

|Category|Item|
|---|---|
|Recommendation|Move to real-time monitoring|
|Recommendation|Adopt a layered verify-then-pay model|
|Recommendation|Build rigorous AI governance|
|Recommendation|Invest in data interoperability|
|Recommendation|Prioritize explainability|
|Limitation|Simulation-based validation rather than live federal data|
|Limitation|High computational cost for retraining and blockchain ledger maintenance|
|Limitation|Limited handling of collusive fraud without graph-based methods|
|Future Work|Graph Neural Networks for fraud rings|
|Future Work|Adversarial machine learning defenses|
|Future Work|Federated learning and secure multi-party computation|
|Future Work|Quantum-resistant cryptography|
|Future Work|Longitudinal impact studies|

attempt to poison predictive models by feeding them misleading data.

3. Privacy-Preserving Computation: Exploring Federated Learning and Secure Multi-Party
Computation (SMPC) to enable cross-agency collaboration on risk models without requiring
agencies to share raw, sensitive PII.

4. Quantum-Resistant Cryptography: Ensuring the blockchain-based audit trails remain secure as
quantum computing matures and threatens current cryptographic standards.

5. Longitudinal Impact Studies: Conducting multi-year evaluations of agencies that adopt these
frameworks to quantify long-term ROI and assess effects on organizational culture and public trust.

**Table 5.1. Key Recommendations, Limitations, and Future Research Directions**

**Category** **Item**

Recommendation Move to real-time monitoring

Recommendation Adopt a layered verify-then-pay model

Recommendation Build rigorous AI governance

Recommendation Invest in data interoperability

Recommendation Prioritize explainability

Limitation Simulation-based validation rather than live federal data

Limitation High computational cost for retraining and blockchain ledger maintenance

Limitation Limited handling of collusive fraud without graph-based methods

Future Work Graph Neural Networks for fraud rings

Future Work Adversarial machine learning defenses

Future Work Federated learning and secure multi-party computation

Future Work Quantum-resistant cryptography

Future Work Longitudinal impact studies

The intersection of AI, large-scale data processing, and public policy holds enormous potential. The goal of
an "improper-payment-free" financial system may never be perfectly achievable, but the tools and
architectures described in this paper bring it meaningfully closer.Ensuring that public funds reach their
intended recipients, for their intended purposes, is both a technical challenge and a civic obligation. This
research contributes to both.

### References

[1] S. D. E. - L. C. USA, and P. R. Vennamaneni, "Real-Time Financial Data Processing Using Apache Spark and

Kafka," International journal of data science and machine learning., 2025. https://doi.org/10.55640/

ijdsml-05-01-16

[2] A. C. P. Malik, "Credit Risk Assessment and Fraud Detection in Financial Transactions Using Machine Learning,"

Journal of Electrical Systems, 2024. https://doi.org/10.52783/jes.1807

[3] V. Chang, S. Sivakulasingam, H. Wang, S. T. Wong, M. A. Ganatra, and J. Luo, "Credit Risk Prediction Using

Machine Learning and Deep Learning: A Study on Credit Card Customers," Risks, 2024. https://

doi.org/10.3390/risks12110174

[4] R. Ming, O. Abdelrahman, N. Innab, and M. H. K. Ibrahim, "Enhancing fraud detection in auto insurance and

credit card transactions: a novel approach integrating CNNs and machine learning algorithms," PeerJ

Computer Science, 2024. https://doi.org/10.7717/peerj-cs.2088

[5] H. O. Bello, A. B. Ige, and M. N. Ameyaw, "Adaptive machine learning models: Concepts for real-time financial

fraud prevention in dynamic environments," World Journal of Advanced Engineering Technology and

Sciences, 2024. https://doi.org/10.30574/wjaets.2024.12.2.0266

[6] F. Arzu, M. Bajwa, Obaidullah, A. Waheed, F. Alam, M. Ali, and et al., "Real-Time Financial Fraud Detection: An

Intelligent Data-Driven Framework Integrating Machine Learning, Stream Processing, and Big Data

Analytics for High-Velocity Transaction Monitoring," The Asian Bulletin of Big Data Management, 2025.

https://doi.org/10.62019/f3c0g313

[7] R. Abi, "AI-Driven Fraud Detection Systems in Fintech Using Hybrid Supervised and Unsupervised Learning

Architectures," International Journal of Research Publication and Reviews, 2025. https://doi.org/10.55248/

gengpi.6.0625.2161

[8] F. Alzaabi, and A. Mehmood, "A Review of Recent Advances, Challenges, and Opportunities in Malicious Insider

Threat Detection Using Machine Learning Methods," IEEE Access, 2024. https://doi.org/10.1109/

access.2024.3369906

[9] USA, and R. K. Alluri, "Universal Data Engineering Frameworks for Cross-Platform Fraud Detection," Journal of

Artificial Intelligence & Cloud Computing, 2025. https://doi.org/10.47363/jaicc/2025(4)468

[10] C. Ying, A. Shi, and X. Li, "Hybrid boosted attention-based LightGBM framework for enhanced credit risk

assessment in digital finance," Humanities and Social Sciences Communications, 2025. https://

doi.org/10.1057/s41599-025-05230-y

[11] K. M. Sujon, R. Hassan, K. Choi, and M. A. Samad, "Accuracy, precision, recall, f1-score, or MCC? empirical

evidence from advanced statistics, ML, and XAI for evaluating business predictive models," Journal Of Big

Data, 2025. https://doi.org/10.1186/s40537-025-01313-4

Science Exceptional Research, 2024. https://doi.org/10.54660/ijsser.2024.3.1.365-386

[13] A. K. Tyagi, S. Dananjayan, D. Agarwal, and H. F. T. Ahmed, "Blockchain-Internet of Things Applications:

Opportunities and Challenges for Industry 4.0 and Society 5.0," Sensors, 2023. https://doi.org/10.3390/

s23020947

[14] I. D. Raji, I. E. Kumar, A. Horowitz, and A. D. Selbst, "The Fallacy of AI Functionality," 2022 ACM Conference

on Fairness, Accountability, and Transparency, 2022. https://doi.org/10.1145/3531146.3533158

[15] O. M. Lehner, K. Ittonen, H. Silvola, E. Strom, and A. Wuhrleitner, "Artificial intelligence based decision-

making in accounting and auditing: ethical challenges and normative thinking," Accounting Auditing &

Accountability Journal, 2022. https://doi.org/10.1108/aaaj-09-2020-4934

[16] O. Akinrinola, C. C. Okoye, O. C. Ofodile, and C. E. Ugochukwu, "Navigating and reviewing ethical dilemmas

in AI development: Strategies for transparency, fairness, and accountability," GSC Advanced Research and

Reviews, 2024. https://doi.org/10.30574/gscarr.2024.18.3.0088

[17] N. Diaz-Rodriguez, J. D. Ser, M. Coeckelbergh, M. L. D. Prado, E. Herrera-Viedma, and F. Herrera, "Connecting

the dots in trustworthy Artificial Intelligence: From AI principles, ethics, and key requirements to responsible

AI systems and regulation," Information Fusion, 2023. https://doi.org/10.1016/j.inffus.2023.101896

[18] R. Schwartz, A. Vassilev, K. Greene, L. Perine, A. Burt, and P. Hall, "Towards a standard for identifying and

managing bias in artificial intelligence," 2022. https://doi.org/10.6028/nist.sp.1270

[19] O. O. Garibay, B. Winslow, S. Andolina, M. Antona, A. Bodenschatz, C. K. Coursaris, and et al., "Six Human-

Centered Artificial Intelligence Grand Challenges," International Journal of Human-Computer Interaction,

2023. https://doi.org/10.1080/10447318.2022.2153320

[20] A. Verma, P. Bhattacharya, N. Madhani, C. Trivedi, B. Bhushan, S. Tanwar, and et al., "Blockchain for Industry

5.0: Vision, Opportunities, Key Enablers, and Future Directions," IEEE Access, 2022. https://doi.org/10.1109/

access.2022.3186892

[21] G. Habib, S. Sharma, S. Ibrahim, I. Ahmad, S. Qureshi, and I. A. Malik, "Blockchain Technology: Benefits,

Challenges, Applications, and Integration of Blockchain Technology with Cloud Computing," Future Internet,

2022. https://doi.org/10.3390/fi14110341

[22] F. Gama, and S. Magistretti, "Artificial intelligence in innovation management: A review of innovation

capabilities and a taxonomy of AI applications," Journal of Product Innovation Management, 2023. https://

doi.org/10.1111/jpim.12698

[23] T. M. Tan, and S. Saraniemi, "Trust in blockchain-enabled exchanges: Future directions in blockchain

marketing," Journal of the Academy of Marketing Science, 2022. https://doi.org/10.1007/s11747-022-00889-0

[24] A. A. Monrat, O. Schelen, and K. Andersson, "A Survey of Blockchain From the Perspectives of Applications,

Challenges, and Opportunities," IEEE Access, 2019. https://doi.org/10.1109/access.2019.2936094

[25] K. Salah, M. H. U. Rehman, N. Nizamuddin, and A. Al-Fuqaha, "Blockchain for AI: Review and Open Research

[26] S. Lin, L. Zhang, J. Li, L. Ji, and Y. Sun, "A survey of application research based on blockchain smart contract,"

Wireless Networks, 2022. https://doi.org/10.1007/s11276-021-02874-x

[27] R. G. Richey, S. Chowdhury, B. Davis-Sramek, M. Giannakis, and Y. K. Dwivedi, "Artificial intelligence in

logistics and supply chain management: A primer and roadmap for research," Journal of Business Logistics,

2023. https://doi.org/10.1111/jbl.12364

