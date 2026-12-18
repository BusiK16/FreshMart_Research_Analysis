# 🛒 FreshMart Business Performance Analysis

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

## 📌 Project Overview

This project investigates the business performance of **FreshMart Supermarkets**, a fictional South African grocery retailer operating 42 stores across Gauteng, Western Cape and KwaZulu-Natal.

The business raised a concern that customer footfall was increasing while sales were not growing at the same rate. The investigation focuses on understanding changes in transaction value and basket size, identifying patterns across customer segments and stores, and developing evidence-based recommendations.

The analysis uses transaction, store and stockout data covering the 2025 calendar year.

## 🎯 Business Objectives

The main objectives of this project are to:

- Investigate changes in transaction volume, revenue and average basket value.
- Identify patterns across loyalty and non-loyalty transactions.
- Analyse performance across store formats and provinces.
- Investigate whether nearby competitor openings are associated with changes in basket behaviour.
- Examine the relationship between stockout events and transaction performance.
- Develop practical recommendations supported by the analysis.

## 🗂️ Dataset

The analysis uses three related datasets:

| Dataset | Description |
|---|---|
| Transactions | Transaction dates, basket values, number of items, loyalty status and payment methods. |
| Stores | Store locations, provinces, formats, floor areas and competitor information. |
| Stockouts | Product category stockout events, affected stores, dates and duration. |

**Dataset coverage:** January–December 2025.

**Business context:** 42 stores across three provinces.

## 🛠️ Tools & Technologies

- **Python** – Data analysis and manipulation.
- **Pandas** – Data cleaning, transformation and aggregation.
- **Databricks** – Notebook-based analysis and data exploration.
- **Matplotlib / Seaborn** – Data visualisation.
- **Microsoft Excel** – Supporting analysis and reporting.
- **Power BI** – Planned interactive dashboard development.

## 🔍 Analysis Process

The project follows a structured business analysis workflow:

1. **Problem Definition** – Translate the business concern into measurable questions and hypotheses.
2. **Data Understanding** – Explore the available datasets, structures and variables.
3. **Data Quality Assessment** – Identify missing values, duplicates and inconsistencies.
4. **Data Preparation** – Clean and transform the data and prepare analytical fields.
5. **Exploratory Data Analysis (EDA)** – Examine trends, distributions and performance patterns.
6. **Segmentation & Investigation** – Compare results across customer groups, stores, provinces, store formats and operational events.
7. **Findings & Recommendations** – Interpret the evidence and identify possible business actions.
8. **Visualisation & Reporting** – Communicate the results through charts, a written report and a planned Power BI dashboard.

## 📊 Key Findings

### 1. Transaction Volume vs Revenue

Comparing the first and second halves of 2025 revealed an important difference between transaction volume and transaction value.

| Metric | H1 | H2 | Change |
|---|---:|---:|---:|
| Transactions | 31,109 | 33,221 | +6.79% |
| Revenue | R9.02m | R8.67m | -3.86% |
| Average Basket Value | R290.01 | R261.10 | -9.97% |
| Average Basket Size | 14.22 | 12.72 | -10.56% |

**Insight:** Transaction volume increased, but customers spent less per transaction on average. This contributed to lower revenue in the second half of the year.

### 2. Customer Spending Segments

Transactions were grouped into low-, medium- and high-spending segments.

- High-spending transactions contributed approximately **59.33% of total revenue**.
- Medium-spending transactions contributed approximately **32.01%**.
- Low-spending transactions contributed approximately **8.67%**.

**Insight:** Higher-value transactions make a substantial contribution to FreshMart's revenue.

### 3. Loyalty Performance

Loyalty transactions recorded a higher average basket value than non-loyalty transactions.

- Loyalty average basket value: **R294.12**
- Non-loyalty average basket value: **R259.79**

**Insight:** Loyalty membership is associated with stronger average transaction value. This relationship does not, by itself, establish causation.

### 4. Competitor Analysis

The investigation compared stores with nearby competitors against stores without nearby competitors, including a before-and-after comparison around competitor opening dates.

**Insight:** Competitor-present stores experienced a decline in average basket value and average items per transaction after competitor openings. These findings indicate an association, not proof that competitor openings caused the decline.

### 5. Stockout Analysis

The analysis identified 119 recorded stockout events, all relating to Household Cleaning products.

- Average stockout duration: approximately 7.59 hours.
- Average basket value on stockout store-days: R232.24.
- Average basket value on days without recorded stockouts: R275.49.

**Insight:** Transactions on stockout store-days had a lower average basket value. Further investigation would be needed to establish the direct impact of stockouts.

## 💡 Business Recommendations

Based on the findings, areas for management attention include:

- **Customer spending:** Investigate ways to encourage larger baskets and improve average transaction value.
- **Loyalty programme:** Evaluate targeted promotions and benefits that encourage repeat purchases and higher-value transactions.
- **Competitor response:** Monitor affected stores and test targeted responses using suitable comparison stores.
- **Stock availability:** Strengthen stock monitoring, particularly for the affected Household Cleaning category.
- **Performance monitoring:** Track revenue, transaction volume, average basket value and average basket size across stores and customer segments.

## ⚠️ Data Limitations

- The available dataset covers 2025 only; a direct comparison with 2024 cannot be performed.
- No footfall variable is available, so the reported increase in footfall and conversion rate cannot be independently verified.
- Spending segments represent transactions rather than unique customers.
- Competitor and stockout comparisons show associations and should not be interpreted as proof of causation.
- The dataset is a representative sample of transactions, not necessarily FreshMart's complete sales records.

## 📁 Project Deliverables

| Deliverable | Description |
|---|---|
| Databricks Notebook | Data preparation, exploration and analysis. |
| Business Analysis Report | Written findings, interpretations and recommendations. |
| Power BI Dashboard | Interactive performance reporting (in development). |

## 👩‍💻 Author

**Busisiwe Khoza**  
Business Analysis & Data Analytics Project  
Bright
