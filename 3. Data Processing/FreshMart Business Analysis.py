# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC #FreshMart Stores Analysis
# MAGIC **Project Overview:** This project investigates the business performance of FreshMart Supermarkets, a fictional South African grocery retailer operating 42 stores across Gauteng, Western Cape and KwaZulu-Natal.
# MAGIC
# MAGIC **Business Problem:** The business raised a concern that customer footfall was increasing while sales were not growing at the same rate. The investigation focuses on understanding changes in transaction value and basket size, identifying patterns across customer segments and stores, and developing evidence-based recommendations.
# MAGIC
# MAGIC The analysis uses transaction, store and stockout data covering the 2025 calendar year, and uses Python to carry out the analysis.

# COMMAND ----------

# MAGIC %md
# MAGIC # 0. Import Libraries

# COMMAND ----------

import pandas as pd 
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. Data Ingestion

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.1 Transactions Table

# COMMAND ----------

# Read delta transactions table from Databricks: calling out spark table
tx= spark.table("freshmart_research.analysis.transactions")

# COMMAND ----------

# Convert Spark table into Pandas Dataframe 
transactions = tx.toPandas()

# COMMAND ----------

# To show the sample of the data
display(transactions)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.2 Stores Table

# COMMAND ----------

# Read delta stores table from Databricks: calling out spark table
stores= spark.table("freshmart_research.analysis.stores")

# COMMAND ----------

# Convert Spark table into Pandas Dataframe 
stores = stores.toPandas()

# COMMAND ----------

# To show the sample of the stores data
display(stores)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3 Stockouts Table 

# COMMAND ----------

# Read delta stockouts table from Databricks: calling out spark table
stockouts= spark.table("freshmart_research.analysis.stockouts")

# COMMAND ----------

# Convert Spark table into Pandas Dataframe 
stockouts = stockouts.toPandas()

# COMMAND ----------

# To show the sample of the stockouts data
display(stockouts)

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. Data Exploration

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.1 Transactions Table 

# COMMAND ----------

# MAGIC %md
# MAGIC ### a. Data Inspection

# COMMAND ----------

# Showing first five rows of table 
transactions.head()

# COMMAND ----------

# Check number of rows and columns 
transactions.shape ### 64330 rows, 9 columns

# COMMAND ----------

# See summary information about transaction table 
transactions.info()
### Observation: change data type for 'transaction_date' (object, date) and 'basket_value_zar' (object, float)

# COMMAND ----------

# Converting observed data types: 

# 1. transcations_date to date
# Standard datetime conversion (Output type: datetime64[ns])
transactions["transaction_date"] = pd.to_datetime(transactions["transaction_date"])





# COMMAND ----------

# 2. basket_value_zar to float
transactions["basket_value_zar"] = transactions["basket_value_zar"].astype(float).round(2)


# COMMAND ----------

# Confirming conversion
transactions.dtypes

# COMMAND ----------

display(transactions)

### Obseravtions:
# "transaction_date" = datetime64
# "basket_value_zar" = float, in two decimal places

# COMMAND ----------

# Summary statistics of numeric data
transactions.describe()

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### b. Data Quality Checks

# COMMAND ----------

# Count unique Transaction ids
transactions['transaction_id'].value_counts().sum()

# COMMAND ----------

# See transaction date range 

# Find earliest and latest dates
earliest_date = transactions['transaction_date'].min()
latest_date = transactions['transaction_date'].max()

print(f"Earliest date: {earliest_date}")
print(f"Latest date:   {latest_date}")



# COMMAND ----------

# Count unique store_ids 
transactions['store_id'].nunique()


# COMMAND ----------

# Checking for Missing Values (null values): counting missing values per column
transactions.isnull().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:** 
# MAGIC - Only customer_id has missing values = 35674,
# MAGIC - 35674 null values, this is 55.45% of FreshMart's customers that are not loyalty members 
# MAGIC - Theses values are not to be treated as bad data, i.e. no cleaning, analysis or replacements are needed as customer_id is unique and cannot be replaced until customer decides to be loyalty member

# COMMAND ----------

# Value_count  "is_loyal_member" to see if the null "customer_id" coincides with it & draw plausible explanation for business problem
transactions["is_loyalty_member"].value_counts()

### Observation:
# the non-loyalty members could be a contributing factor on the less spending observed by the business
# non-loyalty memebers don't get points/ special discounts; making expenditure less 
# also, the stores can't make recommendations or track customer spending due to non-loyalty


# COMMAND ----------

# Do cross valildation of missing values between loyalty member and customer id to see if Yes has not been assigned a null
pd.crosstab(
    transactions['is_loyalty_member'],
    transactions['customer_id'].isnull()
)

# COMMAND ----------

# MAGIC %md
# MAGIC - The number of null values found in the `customer_id` coincide with the number of non-loyalty members, this further supports the factc that the null customer ids are not a data problem to be replaced or imputed

# COMMAND ----------

# Value count of payment method (distinct counts)
transactions["payment_method"].value_counts()

# COMMAND ----------

# Checking for Duplicated rows using f-string

number_of_duplicates=transactions.duplicated().sum()

print(f"The number of duplicates is {number_of_duplicates}")

# COMMAND ----------

# MAGIC %md
# MAGIC - There are no duplicated records

# COMMAND ----------

display(transactions)

# COMMAND ----------

# MAGIC %md
# MAGIC ### c. Initial Retail Performance Analysis (KPIs)
# MAGIC - Total transactions
# MAGIC - Sampled transaction revenue
# MAGIC - Average basket value
# MAGIC - Average basket size

# COMMAND ----------

# Initial retail performance (KPI)

total_transactions = transactions['transaction_id'].nunique()

total_sample_revenue = transactions['basket_value_zar'].sum()

average_basket_value = transactions['basket_value_zar'].mean()

average_basket_size = transactions['num_items'].mean()

print("Total Transactions:", total_transactions)
print("Total Sample Revenue:", total_sample_revenue)
print("Average Basket Value:", average_basket_value)
print("Average Basket Size:", average_basket_size)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.2 Stores Table

# COMMAND ----------

# MAGIC %md
# MAGIC ### a. Basic Data Inspection 

# COMMAND ----------

# Show the first 5 rows 
stores.head()

# COMMAND ----------

# Check number of rows & columns
stores.shape

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - dataframe has 42 rows, 9 columns
# MAGIC
# MAGIC Note:
# MAGIC - One row is given to one store i.e one row per store meaning that duplication may not exist, but we must always do a check to verify

# COMMAND ----------

# See summary information about stores table
stores.info() 



# COMMAND ----------

# See only data types of columns
stores.dtypes

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - `competitor_open_date` indicates that there are twelve(12) competitor stores opened, conversely 30 stores with no competitor stores
# MAGIC - Also, `competitor_open_date` datatype is object, I must convert to date datatype

# COMMAND ----------

# DBTITLE 1,# Converting observed data types:
# Standard datetime conversion (Output type: datetime64[ns])
stores["competitor_open_date"] =pd.to_datetime(stores["competitor_open_date"])

# COMMAND ----------

# Validate conversion of competitor date
print(stores['competitor_open_date'].dtypes)

# COMMAND ----------

# Show stores table 
display(stores)

# COMMAND ----------

# Summary statistics of numeric data
stores.describe()

# COMMAND ----------

# MAGIC %md
# MAGIC ### b. Data Quality Checks 

# COMMAND ----------

# Count unique store ids
stores['store_id'].nunique()

# COMMAND ----------

# Checking open year of stores range
print (stores["opened_year"].min())

print (stores["opened_year"].max())

# COMMAND ----------

# Checking competitor open date range
print (stores["competitor_open_date"].min())

print (stores["competitor_open_date"].max())

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC -  Open dates range from 01 August 2025 to 15 October 2025
# MAGIC - This is 5 years after the max open year of the stores, 2020

# COMMAND ----------

# Checking for Missing Values (null values): counting missing values per column
stores.isnull().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC **Observation:**
# MAGIC - `competitor_open_date` has 30 null values out of 42
# MAGIC - These null values indicate that 30 FreshMart stores do not have competition
# MAGIC - This is 71.42% of competition free stores
# MAGIC

# COMMAND ----------

# Confirming the number of stores that have competition
print(stores["has_nearby_competitor"].value_counts())

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:** 
# MAGIC -  Only 12 competitor stores were opened
# MAGIC - The number of null values found in the `competitor_open_date` (30) coincide with the number of stores that have no nearby competitors (also 30), I will preserve the nulls as important information that will help in establishing how much impact does having or not having nearby competition have on the FreshMart stores.
# MAGIC
# MAGIC Analysis I can do on 12 stores with nearby competitor:
# MAGIC - Find out which stores are affected?
# MAGIC - in which province are they found?
# MAGIC - how have they been affected since the open date of their competitiors?
# MAGIC
# MAGIC This may help identify if competitor stores contribute to the decline and how e.g discounts 

# COMMAND ----------

# See competitor open dates and filter missing values i.e. 'None'
stores[stores["competitor_open_date"].notna()]

# COMMAND ----------

# See names of stores 
store_lookup = (
  stores[['store_id', 'store_name']]
    .drop_duplicates()
    .sort_values('store_id')
)
print(store_lookup)


# COMMAND ----------

# Stores per Province checks: How many stores are in each province check
stores["province"].value_counts()

# COMMAND ----------

# Checking for duplicate store information across rows using f-string
number_of_duplicates=stores.duplicated().sum()

print(f"The number of Duplicates is {number_of_duplicates}")


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - There is no duplicated row or record

# COMMAND ----------

# DBTITLE 1,# Verifying Store Format
# 1. Checking for different values in the store_format column - Select distinct store_column
stores["store_format"].unique()


# COMMAND ----------

# 2. Value Counts store_format - Checking how many times does each row appear in my data
stores["store_format"].value_counts()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC 1. Unique store formats check 
# MAGIC - There are three formats of the stores:
# MAGIC > -  Large - Could be supplying most full grocery and have various product categories,
# MAGIC > -  Medium - Supplying some but not all full grocery and product categories, 
# MAGIC > - and Express - Quick shopping, usually not large sized products, like a quick stop
# MAGIC - What I need to understand if and how each store format can be a factor of customer mix/ shopping trip mix
# MAGIC
# MAGIC 2. Understand how many of each format exist (value counts) 
# MAGIC - Value counts helps count the number of stores in each store format,
# MAGIC > - Medium store format has more stores (18), 
# MAGIC > - followed by Large (14), 
# MAGIC > - and lastly Express (10) out of 42 stores
# MAGIC - We can probably match this to the provinces and see which store_format is dominant in which province/region and that could be use to analyze sales or customer-trip mix changes as a trip segment

# COMMAND ----------

# DBTITLE 1,# Province vs store format distribution check
# 1. Checking unique combinations of province and store
stores[["province", "store_format"]].drop_duplicates().sort_values(
    ["province", "store_format"]
)

## Observation:
# We have 3 provinces in which FreshMart stores are distributed (established),
# Gauteng has all three store formatd,
# KZN has Only Medium and Express
# WC has all three store formats as well,
# Now we need to find out exactly how many each has 

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - There are 3 provinces in which FreshMart stores are distributed (established),
# MAGIC > - Gauteng has all three store formats,
# MAGIC > - KZN has Only Medium and Express
# MAGIC > - WC has all three store formats as well,
# MAGIC - Now I need to find out exactly how many each has 

# COMMAND ----------

# 2. Checking how many stores of each format exist in each province - Count and GroupBy
stores.groupby(["province", "store_format"])["store_id"].nunique().reset_index(
    name="store_count"
) 


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Gauteng has a total of 18 stores, 
# MAGIC > - 3/10 Express, 
# MAGIC > - 6/18 Medium, 
# MAGIC > - and 9/14 Large
# MAGIC - KZN has a total of 11 stores,
# MAGIC > -  5/10 Express, 
# MAGIC > -  6/18 Medium, 
# MAGIC > -  and no Large store
# MAGIC - Western Cape has a total of 13 stores, 
# MAGIC > - 2/10 Express, 
# MAGIC > - 6/18 Medium, 
# MAGIC > - and 5/14 Large
# MAGIC
# MAGIC **Therefore:**
# MAGIC  - Gauteng's dominant store_format is the Large mart
# MAGIC  - KZN's dominant store_format is the Express mart
# MAGIC  - WC's dominant store_format is the Medium mart, almost equally shared with the Large
# MAGIC
# MAGIC All three provinces have equal distribution of the Medium marts 33.33% distribution

# COMMAND ----------

# DBTITLE 1,# Checking floor area of stores
# 1. Describing the numerical data/ summarising the statistical information of the column
stores["floor_area_sqm"].describe().T

# COMMAND ----------

# 2. Checking floor area by store format distribution -  Do different FreshMart store formats have substantially different physical sizes?
stores.groupby("store_format")["floor_area_sqm"].agg(
    ["count", "min", "mean", "median", "max"]
)


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC  - Express stores are generally smaller,
# MAGIC  - Medium stores could be supermarkets as they occupy medium-size floor area,
# MAGIC  - Large stores could be Hypermarkets as the occupy larger-size floor area 
# MAGIC
# MAGIC The store formats represent different shopping environments in terms of size

# COMMAND ----------

# Floor area by Province Check - Within each province, how large are the different store formats?
stores.groupby(
    ["province", "store_format"]
)["floor_area_sqm"].agg(
    ["count", "mean", "median", "min", "max"]
).reset_index()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Store average floor areas are different for each province regardless of store format type:
# MAGIC > -  Gauteng - smallest sized Express marts and Medium marts, Largest Large mart size
# MAGIC > -  KZN - second largest sized marts by average to Western Cape but has the smallest sized recorded Express store
# MAGIC > -  Western Cape - Largest averaged sized marts, but second only to KZN by the Medium sized stores min and max

# COMMAND ----------

# See regional manager store distribution - value counts
stores["region_manager"].value_counts()

# COMMAND ----------

# Verifying stores - Aligning each store_id with its store_name, and see which stores belong to each manager
stores_aligned= stores.sort_values("store_id")

stores_aligned[["store_id", "store_name", "region_manager"]]

# COMMAND ----------

# Group stores by regional manager therof
stores_by_manager = (
    stores.groupby("region_manager") ["store_name"].apply(list)
)

display(stores_by_manager)

# COMMAND ----------

# MAGIC %md
# MAGIC ##2.3 Stockouts Table

# COMMAND ----------

# MAGIC %md
# MAGIC ###a. Basic Data Inspection

# COMMAND ----------

# Show the first five rows of the dataframe
stockouts.head()

# COMMAND ----------

# Checking number of rows and columns
stockouts.shape 

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC Stockout Table has 119 rows and 6 columns: 
# MAGIC - 119 stockout events'
# MAGIC - One row represents one event where the store, date, category affected and duration of hours the stock was out as well as the note informing the event is outlined in the five other columns 

# COMMAND ----------

# See column types and missing values
stockouts.info() 

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:** 
# MAGIC - Empty first column name with no null valules - appears to be the stockout id, how will we call it out 
# MAGIC - No null values
# MAGIC - date data type is an object instead of date, this needs to be changed

# COMMAND ----------

# Datatype conversion of date column from object to datetime
stockouts["date"] = pd.to_datetime(stockouts["date"])

# COMMAND ----------

# Confirming conversion 
stockouts.dtypes

## date is now in datetime format no longer in object

# COMMAND ----------

# Summary statistics of numerical data
stockouts.describe()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Average hours of stockouts is 7.58 hours

# COMMAND ----------

# Display full table 
display(stockouts)

# COMMAND ----------

# MAGIC %md
# MAGIC ###b. Data Quality Check

# COMMAND ----------

# Check unique Stockout ' ' column
stockouts[' '].nunique()

# COMMAND ----------

# Rename the first column ' ' (index 0)
stockouts = stockouts.rename(columns={stockouts.columns[0]: 'stock_out_id'})


# COMMAND ----------

# Verify renaming of first column ' '
stockouts.head()

# COMMAND ----------

# Check unique store id
stockouts['store_id'].nunique()

# COMMAND ----------

# Checking duration_hours range and mean
print (stockouts["duration_hours"].min())

print (stockouts["duration_hours"].mean())

print (stockouts["duration_hours"].max())

# COMMAND ----------

# Count note
stockouts['note'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC - All missed deliveries were during the weekend

# COMMAND ----------

# Checking for Missing values: Counting missing values per column
stockouts.isnull().sum()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - No missing values throughout dataframe to be handled

# COMMAND ----------

# Checking for duplicates using f-string by rows 
number_OF_DUPLICATES = stockouts.duplicated().sum()

print(f"The number of Duplicates is {number_OF_DUPLICATES}")

# COMMAND ----------

display(stockouts)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Stockouts events, duration and day checks

# COMMAND ----------

# DBTITLE 1,# Verifying stores with stockout events
# 1. Distinct count: Finding out the distinct stores with stockout events
stockouts["store_id"].unique()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:** 
# MAGIC - Six store_ids have a record of stockout events, that is 6 out of 42 stores
# MAGIC >  ST1039,
# MAGIC >  ST10140, 
# MAGIC >  ST1006, 
# MAGIC >  ST1024, 
# MAGIC >  ST1041, 
# MAGIC >  and ST1002
# MAGIC - Find out where these stores are located and their format type

# COMMAND ----------

# Verifying length of hours  summary statistics 
stockouts["duration_hours"].describe().T

# COMMAND ----------

# MAGIC %md
# MAGIC  **Observations:** 
# MAGIC  - MIN = 5 hours
# MAGIC  - MAX = 10 hours

# COMMAND ----------

# 2. Value count: Finding out how many times do the stores with stockout events appear in my data
stockouts["store_id"].value_counts()


# COMMAND ----------

# Verifying stockout hours - value count in data 
stockouts["duration_hours"].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Stockouts have persisted for a maximum of 10 hours and that has happened 20 times out of 119. Most stockout duration times are 20 times and above 
# MAGIC  

# COMMAND ----------

# See average stockout value counts
stockouts["duration_hours"].value_counts().mean()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - The **average stockouts events** is **19.83** calculated by total stockouts events divided by the number of stores with stockouts (119/6)
# MAGIC - This means that the chances of stockout events in a month are roughly 63.97% on average where customers will come in and not get the product they want

# COMMAND ----------

# 3. Total stockout hours per store
stockout_hours_by_store = (stockouts.groupby("store_id")["duration_hours"].sum().sort_values(ascending=False))

stockout_hours_by_store

# COMMAND ----------

# 4. Average stockout duration
stockouts["duration_hours"].mean().round(2)

# COMMAND ----------

# 5.Stockout events by day of the week - which days are mostly affected by the events

# a. Creating the day of the week 
stockouts["day_of_week"] = stockouts["date"].dt.day_name()

# COMMAND ----------

# b. Check how many stockout incidents occur in each day 
stockouts["day_of_week"].value_counts()

## Observations:
# Stockouts happen during the weekend at an almost equal count and not during the week according to this sample data

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Stockouts happen during the weekend at an almost equal count and not during the week according to this sample data

# COMMAND ----------

# c. Checking which days have stockouts and how long they last

stockouts.groupby("day_of_week") ["duration_hours"].agg(
        ["count", "sum", "mean"]
    )


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Saturday stockout hours are 11 hours more than Sundays, however both days sustain a long period of time without stock. 
# MAGIC - Saturday has a slightly higher average stovkourt duration than Sunday - 7.70 vs 7.47 hours

# COMMAND ----------

# Verifying category affected by stockouts
stockouts["category"].value_counts()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Only one category is affected by all 119 stockouts - Household cleaning
# MAGIC - Other categories are not given
# MAGIC - This could mean that Household Cleaning products are in high demand hence a report on stockouts, or 
# MAGIC - This could direct us to the possible reason why there is a decline - product availability (hypothesis point)

# COMMAND ----------

# MAGIC %md
# MAGIC #3. Overall Retail performance analysis
# MAGIC - Investigating the business problem - What happened to FreshMart's retail performance during 2025?
# MAGIC > - Transaction trends
# MAGIC > - Revenue Trends
# MAGIC > - Average baket value
# MAGIC > - Average basket size
# MAGIC > - First-half vs second-half comparison

# COMMAND ----------

# MAGIC %md
# MAGIC ##3.1 Transaction trends analysis 
# MAGIC - How does transaction activity change throughout the year/ distributed across 12 months?

# COMMAND ----------

# Calculate number of unique transactions per month 

#1. Extract month from transaction_date 
transactions['month_num'] = transactions['transaction_date'].dt.month

# COMMAND ----------

# Group transactions by month and count unique transactions per month
monthly_transactions = (
    transactions.groupby(transactions['month_num'])['transaction_id']
    .nunique()
    .reset_index(name='unique_transactions')
)

print(monthly_transactions)

# COMMAND ----------

# MAGIC %md
# MAGIC - November has more transactions recorded at 5829, followed by December at 5674, and August at 5599

# COMMAND ----------

# Visualize monthly transactions trend


# 1. Create the figure and set size
plt.figure(figsize=(10, 5))

# 2. Plot the line with markers for each data point
plt.plot(
    monthly_transactions['month_num'],
    monthly_transactions['unique_transactions'],
    marker='o',
    linewidth=2,
    color='#2b5c8f',
)

# 3. Add titles, labels, and gridlines
plt.title('Monthly Transaction Trends', fontsize=14, fontweight='bold')
plt.xlabel('Month', fontsize=11)
plt.ylabel('Number of Transactions', fontsize=11)
plt.grid(True, linestyle='--', alpha=0.6)

# 4. Display the chart
plt.tight_layout()
plt.show()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - November has the highest transaction volume 
# MAGIC - February has the lowest transaction volume
# MAGIC - Transactionactivity generally increased towards the end of the year or final months although there were fluctuations
# MAGIC - December experoenced a slight decline from November 

# COMMAND ----------

# MAGIC %md
# MAGIC ###3.2 Monthly revenue and Basket Value analysis
# MAGIC - Which months generate more or less revenue?
# MAGIC - How nuch are customers spending per transaction?
# MAGIC - Establish whether high monthly transaction volume transaltes to high monthly revenue, and whether its average basket values tells a different story (especially November)

# COMMAND ----------

# Calculate total sampled revenue and average basket value per month

monthly_performance = (
    transactions.groupby('month_num')
    .agg(
        total_revenue=('basket_value_zar', 'sum'),
        average_basket_value=('basket_value_zar', 'mean')
    )
    .reset_index()
)

print(monthly_performance)

# COMMAND ----------


import matplotlib.ticker as ticker

# 1. Create the figure and primary axis (for Total Revenue)
fig, ax1 = plt.subplots(figsize=(10, 5))

# Plot Total Revenue as bars
color_rev = '#2b5c8f'
ax1.bar(
    monthly_performance['month_num'],
    monthly_performance['total_revenue'],
    color=color_rev,
    alpha=0.7,
    label='Total Revenue',
)
ax1.set_xlabel('Month', fontsize=11)
ax1.set_ylabel('Total Revenue (ZAR)', color=color_rev, fontsize=11)
ax1.tick_params(axis='y', labelcolor=color_rev)
ax1.set_xticks(monthly_performance['month_num'])  # Show every month number

# Format left Y-axis with 'R' currency prefix and commas
ax1.yaxis.set_major_formatter(ticker.StrMethodFormatter('R{x:,.0f}'))

# 2. Create a second Y-axis sharing the same X-axis (for Average Basket Value)
ax2 = ax1.twinx()
color_avg = '#d95f02'
ax2.plot(
    monthly_performance['month_num'],
    monthly_performance['average_basket_value'],
    color=color_avg,
    marker='o',
    linewidth=2.5,
    label='Avg Basket Value',
)
ax2.set_ylabel('Average Basket Value (ZAR)', color=color_avg, fontsize=11)
ax2.tick_params(axis='y', labelcolor=color_avg)

# Format right Y-axis with 'R' currency prefix
ax2.yaxis.set_major_formatter(ticker.StrMethodFormatter('R{x:,.0f}'))

# 3. Title, gridlines, and layout
plt.title(
    'Monthly Total Revenue vs. Average Basket Value',
    fontsize=14,
    fontweight='bold',
)
ax1.grid(True, axis='y', linestyle='--', alpha=0.5)
fig.tight_layout()
plt.show()


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Average basket value is declining 
# MAGIC > - In January, the average basket value was R299.82 and in December it was R248.56, this is a 17.1% decline between these two months
# MAGIC > - This suggests that the amount customers spend per transaction is an important area requiring investigation
# MAGIC
# MAGIC - Revenue fluctuates
# MAGIC > - Unlike average basket value, revenue doesn't decrease every month or decline constantly, it fluctuates between approximately R1.40 million and R1.55 million
# MAGIC > - This means tha transaction volume and avergae basket vakue are moving differently
# MAGIC
# MAGIC - High transaction volume does not necessarily translate to higher revenue
# MAGIC > - November had the highest transaction volume at 5829 transactions, but its sample revenue was R1.47 million compared to January whose transaction volume was 5175, yet its sample revenue was R1.55 million

# COMMAND ----------

# Average basket value per transaction
average_basket_value = transactions['basket_value_zar'].sum() / total_transactions
print(f"Average basket value:{average_basket_value:.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ########Average Daily Transaction and Revenue Performance
# MAGIC - Finding out the effect of length of month on transaction volume,for example, if November has the highest monthly transactions but February has the lowest, could the difference become smaller when we compare average daily transactions instead?

# COMMAND ----------

import calendar

# COMMAND ----------


# Check each month number in your column
monthly_performance['days_in_month'] = monthly_performance['month_num'].apply(
    lambda m: calendar.monthrange(2025, m)[1]
)


# COMMAND ----------

# 1. Include transaction_count in existing monthly aggregation
monthly_performance = (
    transactions.groupby('month_num')
    .agg(
        total_revenue=('basket_value_zar', 'sum'),
        average_basket_value=('basket_value_zar', 'mean'),
        transaction_count=('transaction_id', 'nunique'),  # or 'count'
    )
    .reset_index()
)

# 2. Get the exact days in each month using calendar.monthrange(year, month)
# Note: monthrange returns (first_weekday, number_of_days), so index [1] gets the days
year = 2026
monthly_performance['days_in_month'] = monthly_performance['month_num'].apply(
    lambda m: calendar.monthrange(2025, m)[1]
)

# 3. Calculate average daily transactions and average daily revenue
monthly_performance['avg_daily_transactions'] = (
    monthly_performance['transaction_count']
    / monthly_performance['days_in_month']
)
monthly_performance['avg_daily_revenue'] = (
    monthly_performance['total_revenue'] / monthly_performance['days_in_month']
)

print(
    monthly_performance[[
        'month_num',
        'days_in_month',
        'avg_daily_transactions',
        'avg_daily_revenue',
    ]]
)


# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - February had fewer total transactions than January, but its average daily transaction activity was actually higher
# MAGIC - Highest daily transaction volume is still November with 194.30 and the lowest is January with 166.93,
# MAGIC - Whilst highest sampled daily revenue is recorded in February at R51,178.62, and lowest in December at R45,494.
# MAGIC **An emerging pattern**
# MAGIC Look at July through December:
# MAGIC - Average basket value continues declining
# MAGIC - Daily revenue generally weakens, despite some fluctuations
# MAGIC - Daily transaction activity increases, particularly in November

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.3 Monthly Average Basket Size Analysis
# MAGIC - Are customers purchasing fewer items per transaction as the year progresses?

# COMMAND ----------

# Calculating average basket size per year
total_transactions = transactions['transaction_id'].nunique()

# Average items (units) per basket
avg_basket_units = transactions['num_items'].sum() / total_transactions

print(f"Average basket size (units): {avg_basket_units:.2f}")


# COMMAND ----------

# Calculating average basket size change per month

monthly_basket_size = (
    transactions.groupby('month_num')
    .agg(
        average_items=('num_items', 'mean')
    )
    .reset_index()
)

print(monthly_basket_size)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - The number of items per basket decreses or declines from 14.75 items in January to 12.06 items in December, that is 18.2%, just as the average basket value calculated in 3.3
# MAGIC - Previously, we found out that customers were spending fewer Rands per transaction. Now we have evidence that they are also purchasing fewer items per transaction, this suggests that basket value and basket size are declining for FreshMart: 
# MAGIC 1. January has the highest average basket size.
# MAGIC 2. December has the lowest average basket size.
# MAGIC 3. The general direction is downward, although June shows a temporary recovery from May
# MAGIC  
# MAGIC Comparing the average basket value and size: 
# MAGIC - Average basket value in January is R299.82 and in December R248.56, the change is -17.1%
# MAGIC - Average basket size in January is 14.75	and in December 12.06, the change is -18.2%
# MAGIC > - The decline in average basket size is slightly greater than the decline in average basket value
# MAGIC > - This suggests that customers are purchasing fewer items per transaction, alongside spending less money per transaction
# MAGIC
# MAGIC Further investigation is required to determine whether this pattern is associated with changing customer composition, purchasing behaviour, store characteristics, competition or product availability.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4 First-Half versus Second-Half Performance Comparison
# MAGIC
# MAGIC - I will calculate the average basket value and basket size from the underlying transactions in each half (H1 and H2), rather than averaging the six monthly averages. This ensures each transaction is weighted equally.

# COMMAND ----------

# Ensure transaction_date is in datetime format
transactions['transaction_date'] = pd.to_datetime(transactions['transaction_date'])

# COMMAND ----------

# 1. Create the 'half_year' column (e.g., '2026-H1', '2026-H2')
half = np.where(transactions['transaction_date'].dt.month <= 6, 'H1', 'H2')
transactions['half_year'] = transactions['transaction_date'].dt.year.astype(str) + '-' + half

# 2. Aggregate underlying totals per half_year
half_summary = (
    transactions.groupby('half_year')
    .agg(
        total_units=('num_items', 'sum'),
        total_revenue=('basket_value_zar', 'sum'),
        unique_transactions=('transaction_id', 'nunique')
    )
    .reset_index()
)

# 3. Divide totals by unique transactions for true half-year averages
half_summary['avg_basket_size'] = (
    half_summary['total_units'] / half_summary['unique_transactions']
)
half_summary['avg_basket_value'] = (
    half_summary['total_revenue'] / half_summary['unique_transactions']
)

display(half_summary)


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - FreshMart processed more transactions in the second half of 2025, but generated less revenue, sold fewer items and achieved a lower average basket value than in the first half

# COMMAND ----------

# DBTITLE 1,Calculate percentage changes
# Ensure rows are sorted chronologically first
half_summary = half_summary.sort_values('half_year').reset_index(drop=True)

# List the KPI columns you want to compare
kpis = ['total_revenue', 'unique_transactions', 'avg_basket_size', 'avg_basket_value']

# Calculate percentage change from the previous half (H1 -> H2)
pct_changes = half_summary[kpis].pct_change() * 100

# Add as new columns with a '_pct_change' suffix
for col in kpis:
    half_summary[f'{col}_pct_change'] = pct_changes[col].round(2)

display(half_summary)


# COMMAND ----------

# Set half_year as index and transpose so KPIs are rows and H1/H2 are columns
comparison = half_summary.set_index('half_year').T

# Calculate % change from H1 to H2
comparison['pct_change'] = ((comparison['2025-H2'] - comparison['2025-H1']) / comparison['2025-H1'] * 100).round(2)

print(comparison)


# COMMAND ----------

# H1 vs H2 performance visualisation

kpis = [
    'Transactions',
    'Revenue',
    'Average Basket Value',
    'Average Basket Size'
]

changes = [6.79, -3.86, -9.97, -10.56]

colors = ['green' if x > 0 else 'red' for x in changes]

plt.figure(figsize=(9, 5))

plt.bar(kpis, changes, color=colors)

plt.axhline(0, color='black', linewidth=0.8)

plt.title('H1 vs H2 Performance Change (%)')
plt.ylabel('Percentage Change (%)')
plt.xticks(rotation=20)

for i, value in enumerate(changes):
    plt.text(i, value, f'{value:.2f}%',
             ha='center',
             va='bottom' if value > 0 else 'top')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC There is a divergence between transaction activity and basket performance
# MAGIC - FreshMart recorded higher transaction activity in the second half of 2025, but lower revenue, fewer items sold and weaker average basket metrics
# MAGIC > 1. Transaction volume increased by 6.8% between H1 and H2.
# MAGIC > 2. Revenue decreased by 3.9%.
# MAGIC > 3. Average basket value decreased by approximately 10%.
# MAGIC > 4. Average basket size decreased by approximately 10.6%.
# MAGIC
# MAGIC - Important business insights:
# MAGIC
# MAGIC A. More transactions are not translating into more revenue.
# MAGIC - FreshMart processed 2,112 additional unique transactions in H2, yet revenue decreased by R348 004.66
# MAGIC - This suggests that the increase in transaction activity was insufficient to compensate for lower average spending per transaction
# MAGIC
# MAGIC B. Customers are purchasing fewer items.
# MAGIC - Average basket size declined from 14.22 to 12.72 items
# MAGIC - This supports my earlier observation that the problem is not exclusively about rand spending. Purchasing quantities have also weakened.
# MAGIC
# MAGIC These findings suggests that the increase in transaction volume is masking underlying weakness in purchasing activity per transaction.

# COMMAND ----------

# MAGIC %md
# MAGIC **Additional Observation from H1 and H2 comparison:**
# MAGIC
# MAGIC FreshMart's management claims footfall increased by 6% and my analysis shows that transactions increased by 6.8% between H1 and H2.
# MAGIC Can we use this to confirm management's footfall claim?
# MAGIC - I have thought carefully about the concepts of footfall vs completed transactions and I would say we cannot use the results to confirm the management's claim of increase in footfall, as the number of people entering a store does not always mean that they will all complete a transaction, also we don't have data on footfall on any of our dataset if number of transaction translated to number of walk ins.
# MAGIC - Consequently, the relationship between footfall and transaction conversion cannot be established, and conversion rate cannot be calculated using the available data. Conversion rate = (transactions/ footfall) * 100
# MAGIC - The reported footfall increase will therefore be treated as management-provided context rather than a verified analytical finding.
# MAGIC
# MAGIC **Recommendation:**
# MAGIC FreshMart should consider implementing a reliable footfall measurement system, such as store entrance people counters, and integrating those figures with transaction data.
# MAGIC
# MAGIC This would allow management to monitor:
# MAGIC - Store visitor numbers.
# MAGIC - Completed transactions.
# MAGIC - Visitor-to-transaction conversion rate.
# MAGIC - Conversion trends by store and trading period.
# MAGIC That would help distinguish between a traffic problem and a conversion problem.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4: Performance Segmentation.
# MAGIC Investigating where the performance problem is concentrated across FreshMart's 42 stores, provinces and store formats
# MAGIC - Here I will introduce the Stores table and join it to Transactions using store_id
# MAGIC
# MAGIC I want to answer these questions:
# MAGIC - Which provinces are underperforming?
# MAGIC - Which store formats are affected?
# MAGIC - Which individual stores are driving the decline? Is the decline affecting all FreshMart stores or are particular stores and regions contributing to the problem? 
# MAGIC - Are the results consistent across all 42 stores?
# MAGIC
# MAGIC Sub-sections:
# MAGIC
# MAGIC 4.1 Joining Transactions and Stores - Establish the relationship between the two tables 
# MAGIC
# MAGIC 4.2 Store-level performance - Identify high- and low-performing stores
# MAGIC
# MAGIC 4.3 Provincial performance - Compare performance across provinces
# MAGIC
# MAGIC 4.4 Store format analysis - Compare Large, Medium and Express stores
# MAGIC
# MAGIC 4.5 Performance concentration - Identify whether the decline is widespread or concentrated in particular locations

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 Joining Transactions and Stores 

# COMMAND ----------

# DBTITLE 1,# Validating the join keys/ table relationships
# Check unique stores in Stores table
stores['store_id'].nunique()

# COMMAND ----------

# Check for duplicate store IDs
stores['store_id'].duplicated().sum()

# COMMAND ----------

# Check unique stores in Transactions table
transactions['store_id'].nunique()

# COMMAND ----------

# Check whether all store ids exist in the stores table

set(transactions['store_id']) - set(stores['store_id'])

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations of re-validation:**
# MAGIC - There are 42 unique stores in Stores, 0 duplicate store IDs in Stores, and  42 unique stores in Transactions
# MAGIC - An empty set is returned meaning that the store IDs exist in both tables

# COMMAND ----------

# DBTITLE 1,Joining
# Join transactions with stores
retail_data = transactions.merge(
    stores,
    on='store_id',
    how='left',
    validate='many_to_one',
    indicator=True
)

# COMMAND ----------

# DBTITLE 1,Validate join
# Check the new dataset shape from join
retail_data.shape

# COMMAND ----------

# Check whether all transactions matched a store
retail_data['_merge'].value_counts()

# COMMAND ----------

# Check for unmatched records
retail_data['_merge'].value_counts(normalize=True) * 100

# COMMAND ----------

# Remove temporary merge indicator
retail_data = retail_data.drop(columns=['_merge'])

# COMMAND ----------

# MAGIC %md
# MAGIC ** Observation from join validation:**
# MAGIC - 64,330 rows retained
# MAGIC - 64,330 matched records
# MAGIC - 0 unmatched records
# MAGIC - No increase in transaction counts

# COMMAND ----------

# MAGIC %md
# MAGIC ##4.2 Store-Level Performance Analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ######4.2.1 Investigating individual performance of the 42 stores

# COMMAND ----------

# Establish store-level kpis

store_performance = (
    retail_data.groupby('store_id')
    .agg(
        total_transactions = ('transaction_id', 'nunique'),
        total_revenue=('basket_value_zar', 'sum'),
        average_basket_value=('basket_value_zar', 'mean'),
        avg_basket_size =('num_items','mean')
    ).reset_index().sort_values(by='total_revenue', ascending=False)
)

display(store_performance)

# COMMAND ----------

# Identify 5 lowest performing stores
store_performance.sort_values(
    by='total_revenue',
    ascending=True
).head(5)

# COMMAND ----------

# Identify the five lowest revenue stores visualisation

lowest_stores = store_performance.sort_values(
    'total_revenue',
    ascending=True
).head(5)

# Plot store revenue

plt.figure(figsize=(8, 5))

plt.barh(
    lowest_stores['store_id'],
    lowest_stores['total_revenue'],
    color='#2E7D32'
)

plt.title('Five Lowest-Performing Stores by Revenue')
plt.xlabel('Total Revenue (R)')
plt.ylabel('Store ID')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC The lowest revenue stores are not necessarily the stores with the weakest customer spending because a look at their average basket value is much closer and some even more than the high revenue stores, this suggest that the problem is not specifically low customer spending, but we can look at factors such as size of the store and number of transactions consequently because that could also suggest that there could be fewer customers that even if they are high contributing customers or spend roughly the same as with other high revenue stores customers, their number might limit the revenue, the fewer the transactions could also mean that the stores might be experiencing few customers, with customers buying large once off goods that increases average basket value but not enough to generate a much higher revenue.
# MAGIC
# MAGIC We have store characteristics available, so we can compare:
# MAGIC - Store format
# MAGIC - Floor area
# MAGIC - Province
# MAGIC - Nearby competitor presence

# COMMAND ----------

# MAGIC %md
# MAGIC #######4.2.2 Store Format Performance (Large, Medium, Express)
# MAGIC

# COMMAND ----------

# Check available store format and count
retail_data['store_format'].value_counts()

# COMMAND ----------

# Establish store format performance kpis

store_format_performance= (
    retail_data.groupby('store_format')
    .agg(
        num_of_stores = ('store_id', 'nunique'),
        total_transactions = ('transaction_id', 'nunique'),
        total_revenue=('basket_value_zar', 'sum'),
        average_basket_value=('basket_value_zar', 'mean'),
        avg_basket_size =('num_items','mean')
    ).reset_index().sort_values(by='total_revenue', ascending=False)
)

display(store_format_performance)

# COMMAND ----------

transactions['transaction_id'].nunique()

# COMMAND ----------

# Percentage of each store format's transactions out of the total (64,330)
store_format_pct = (
    store_format_performance
    .assign(
        pct_of_total_transactions=(
            store_format_performance['total_transactions'] /
            store_format_performance['total_transactions'].sum() * 100
        ).round(2)
    )
    [['store_format', 'total_transactions', 'pct_of_total_transactions']]
)

display(store_format_pct)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - The store format that generates the **most revenue** is the **Large store format** with a total sample revenue of R8 625,656.24; it also has the most transaction volume of 31,441 out of 64330, that is 48.87% of the total transactions.
# MAGIC > - These results could be because we have 14 large stores, compared with 18 medium stores and 10 Express stores, and revenue per store is calculated by dividing the total revenue by the number of stores. So, a higher revenue could partly be explained by the number of transactions and the number of stores.
# MAGIC - The store format that has the** highest average basket value** is the **Medium store format** at R276.68 and it also has the highest average baasket size of 13.52 although the rest of the store formats have a slight difference, as the average basket size for all is around 13.43. It is followed by Large store format with an average basket value of R274.34 and a n average basket size of 13.42, and the last one is Express store format with an average basket value of R273.05 and an average basket size of 13.30
# MAGIC - Although the Large store format has the highest overall total sample revenue, it does not necessarily have the strongest customer spending when you look at the average basket value, there is a difference of R2.34 between it and the second highest revenue generating store format, it is not a lot, but it is an observed difference.
# MAGIC > - This observation demonstrates the difference between two concepts:
# MAGIC > - Revenue performance: How much money the store generates overall
# MAGIC > - Customer spending performance: How much customers spend per transaction
# MAGIC > - A store can generate more revenue because it processes more transactions, without necessarily having customers who spend more per visit

# COMMAND ----------

# MAGIC %md
# MAGIC ########### Compare revenue per store across formats
# MAGIC Seeing that these store formats are not distributed equally and it can be easy to assume that a store format with a large number of distributions should generate more revenue or be more productive because it has lots of stores in different locations; I will calculate these three measures for each store format:
# MAGIC - Average transactions per store
# MAGIC - Average revenue per store
# MAGIC - Average basket value
# MAGIC To establish whether Large stores generate more revenue because each store processes more transactions, because customers spend more, or simply because there are more stores in that format

# COMMAND ----------

# Compare revenue per store across formats

format_per_store = (
    store_format_performance
    .assign(
        avg_transactions_per_store=(
            store_format_performance['total_transactions'] /
            store_format_performance['num_of_stores']
        ).round(2),
        avg_revenue_per_store=(
            store_format_performance['total_revenue'] /
            store_format_performance['num_of_stores']
        ).round(2)
    )
    .rename(columns={'average_basket_value': 'avg_basket_value'})
    [['store_format', 'num_of_stores',
      'avg_transactions_per_store', 'avg_revenue_per_store', 'avg_basket_value']]
)

display(format_per_store)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC
# MAGIC **Finding 1: Large stores generate more revenue per location.**
# MAGIC
# MAGIC - > Even after accounting for the number of stores, Large stores still generate substantially more revenue per store.
# MAGIC - > This is important because it tells us their higher total revenue is not simply a consequence of having 14 stores.
# MAGIC
# MAGIC **Finding 2: Transaction volume appears to be the strongest revenue driver across formats.**
# MAGIC
# MAGIC - Large stores process approximately 2,246 transactions per store, compared with 1,376 for Medium stores.
# MAGIC - Yet their average basket values are very close:
# MAGIC > -  Large: R274.34
# MAGIC > - Medium: R276.69
# MAGIC > - Express: R273.05
# MAGIC This suggests that the revenue advantage of Large stores is primarily associated with higher transaction volume rather than higher spending per transaction.
# MAGIC
# MAGIC **Finding 3: Customer spending is relatively consistent across formats.**
# MAGIC
# MAGIC - The difference between the highest and lowest average basket value is only R3.64
# MAGIC - This suggests that store format is not associated with a substantial difference in average spending per transaction in this dataset
# MAGIC - However, it doesn't mean individual customer behaviour is identical

# COMMAND ----------

# MAGIC %md
# MAGIC ######## Transaction performance by store format
# MAGIC I want to investigate whether the three store formats experienced similar transaction patterns throughout 2025, to go back to the management's concern that FreshMart is experiencing declining transactions despite management reporting increased footfall. I We want to establish whether the transaction decline is concentrated in particular store formats.
# MAGIC
# MAGIC In particular, I will consider:
# MAGIC - Did all formats experience declining transactions towards the second half?
# MAGIC - Did one format experience a sharper decline?
# MAGIC - Were some formats more resilient than others?

# COMMAND ----------

# Monthly transactions by store format

monthly_format_transactions = (
    retail_data
    .assign(month=retail_data['transaction_date'].dt.to_period('M'))
    .groupby(['store_format', 'month'])
    .agg(monthly_transactions=('transaction_id', 'nunique'))
    .reset_index()
    .sort_values(['store_format', 'month'])
)

display(monthly_format_transactions)

# Pivot view: one row per month, one column per store format
monthly_format_pivot = (
    monthly_format_transactions
    .pivot(index='month', columns='store_format', values='monthly_transactions')
)

display(monthly_format_pivot)


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Large stores consistently have the highest transaction volumes
# MAGIC - November is the highest transaction month for Large stores
# MAGIC - Express stores also peak in October
# MAGIC - Medium stores peak in November and December
# MAGIC
# MAGIC An important observation: These numbers do not show a consistent decline across all three formats in the second half. In fact, several months in the second half show stronger transaction activity.

# COMMAND ----------

# Percentage change in transactions between first half (Jan-Jun) and second half (Jul-Dec) by store format

retail_data['half'] = np.where(
    retail_data['transaction_date'].dt.month <= 6,
    'H1',
    'H2'
)

half_year_transactions = (
    retail_data.groupby(['store_format', 'half'])
    .agg(transactions=('transaction_id', 'nunique'))
    .reset_index()
    .pivot(index='store_format', columns='half', values='transactions')
    .rename(columns={'H1': 'first_half', 'H2': 'second_half'})
    .reset_index()
)

half_year_transactions['pct_change'] = (
    (half_year_transactions['second_half'] - half_year_transactions['first_half'])
    / half_year_transactions['first_half'] * 100
).round(2)

display(half_year_transactions)


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - All three store formats experienced a positive trend or increase in the transaction volume in the second half
# MAGIC - These results challenge the inintial assumption that FreshMart's transaction decline is affecting all store formats
# MAGIC - Some insightful obseervations:
# MAGIC **1. Large stores experienced the strongest growth **
# MAGIC
# MAGIC - At 7.27%, Large stores recorded the highest percentage increase
# MAGIC - This reinforces our earlier observation that Large stores are important contributors to FreshMart's transaction activity
# MAGIC
# MAGIC **2. Express stores experienced the slowest growth**
# MAGIC
# MAGIC - At 4.77%, Express stores had the smallest increase
# MAGIC - This doesn't mean they performed poorly, but their growth was slower relative to the other formats
# MAGIC
# MAGIC **3. There is no evidence of a format-wide transaction decline**
# MAGIC
# MAGIC - The overall business problem concerns declining transactions, yet all three formats show positive H2 growth
# MAGIC - I might need to investigate whether FreshMart could be experiencing a situation where transaction volumes are increasing, but revenue performance is weakening because customers are spending less per transaction.

# COMMAND ----------

# MAGIC %md
# MAGIC ###4.3 Store Characteristics and Performance
# MAGIC
# MAGIC The objective is to investigate whether differences in store characteristics help explain differences in transactions, revenue and customer spending
# MAGIC 1. Store size 
# MAGIC 2. Nearby competitor presence
# MAGIC 3. Competitor opening dates
# MAGIC 4. Store-level transaction and revenue differences

# COMMAND ----------

# MAGIC %md
# MAGIC #######4.3.1 Store size 
# MAGIC - Investigate whether store size is associated with performance

# COMMAND ----------

# Inspect available store characteristics
list(stores.columns)

# COMMAND ----------

# Show table to see more attributes
display(stores.head())

# COMMAND ----------

# DBTITLE 1,Store_size
# Investigate the relationship between floor size and store performance
store_size_performance = retail_data.groupby(
    ['store_id', 'floor_area_sqm']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    total_revenue=('basket_value_zar', 'sum'),
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

display(store_size_performance.head())

# COMMAND ----------

# MAGIC %md
# MAGIC **Observationos:**
# MAGIC - Store size and revenue may be related. For example, ST1004 is considerably larger and has more transactions and revenue.
# MAGIC -  However, ST1001 and ST1002 remind us that size alone may not explain performance because ST1002 has the smallest floor size but has more transaction volumr than ST1003 and ST1005, it is also third on total revenue and has the highest average basket value of all

# COMMAND ----------

# Check correlation between store size and performance

store_size_performance[
    ['floor_area_sqm', 'total_transactions',
     'total_revenue', 'average_basket_value']
].corr().round(2)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC
# MAGIC - Store floor area has a very strong positive correlation with transaction volume (0.94) and total revenue (0.95)
# MAGIC - Transaction volume and total revenue have an almost perfect positive correlation (1.00), suggesting that stores generating more transactions generally generate more revenue
# MAGIC - However, floor area has a very weak relationship with average basket value (0.09)
# MAGIC
# MAGIC **Interpretation:**
# MAGIC
# MAGIC Store size appears to be more closely associated with the volume of customer transactions than with individual customer spending behaviour. Larger stores generally generate higher revenue because they process more transactions, rather than because customers necessarily spend more per visit.
# MAGIC
# MAGIC This suggests that transaction volume is an important driver of revenue differences across FreshMart stores.

# COMMAND ----------

# DBTITLE 1,Store age and Performance
# Calculate store age - how long the store has been operating 

stores['store_age'] = 2025 - stores['opened_year']

display(stores[['store_id', 'opened_year', 'store_age']].head())

# COMMAND ----------

# DBTITLE 1,Investigate relationship between store age and store performance
# Join store age with store performance

store_age_performance = store_size_performance.merge(
    stores[['store_id', 'store_age']],
    on='store_id',
    how='left'
)

display(store_age_performance.head())

# COMMAND ----------

# DBTITLE 1,Check correlation
# Check relationship between store age and performance

store_age_performance[
    ['store_age', 'total_transactions',
     'total_revenue', 'average_basket_value']
].corr().round(2)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC
# MAGIC - Store age has a very weak negative correlation with transaction volume (-0.09) and total revenue (-0.11)
# MAGIC - Average basket value also has a weak negative correlation with store age (-0.22)
# MAGIC
# MAGIC **Interpretation:**
# MAGIC
# MAGIC The findings suggest that store age is not a strong indicator of retail performance. Older stores do not necessarily generate more transactions or revenue than newer stores.
# MAGIC
# MAGIC Unlike store size, which showed strong positive relationships with transactions and revenue, store age does not appear to be an important differentiating factor in store performance.
# MAGIC
# MAGIC Further investigation should therefore focus on other store characteristics that may explain differences in performance.

# COMMAND ----------

# MAGIC %md
# MAGIC ####### 4.3.2 Competitor presence - Competitive impact
# MAGIC This is particularly important because we already established that:
# MAGIC - 30 stores have no nearby competitor.
# MAGIC - 12 stores have nearby competitors.
# MAGIC - All 42 stores are represented in our transactions data.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Competitor Presence and Store Performance
# Join competitor information with store performance

competitor_performance = store_size_performance.merge(
    stores[['store_id', 'has_nearby_competitor']],
    on='store_id',
    how='left'
)

display(competitor_performance.head())

# COMMAND ----------

# Compare performance by competitor presence

competitor_summary = competitor_performance.groupby(
    'has_nearby_competitor'
).agg(
    num_stores=('store_id', 'nunique'),
    total_transactions=('total_transactions', 'sum'),
    total_revenue=('total_revenue', 'sum'),
    average_basket_value=('average_basket_value', 'mean')
).reset_index()

display(competitor_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Stores with nearby competitors generate fewer transactions compared to those that do not have competition
# MAGIC - The total revenue is also lower for them, however there are 30 stores in this group compared with only 12 in the competitor group so comparing total revenue alone would be misleading
# MAGIC - Stores with nearby competitors have a lower average basket value:
# MAGIC > - No competitors: R278.58
# MAGIC > - Nearby competitors: R266.07
# MAGIC That's a difference of approximately R12.51 per transaction.
# MAGIC
# MAGIC This suggests that customers shopping at stores with nearby competitors spend slightly less per transaction on average.

# COMMAND ----------

# Compare average performance per store - see if an individual store with nearby competitors actually perform worse than an individual store without nearby competitors

competitor_per_store = competitor_performance.groupby(
    'has_nearby_competitor'
).agg(
    avg_transactions=('total_transactions', 'mean'),
    avg_revenue=('total_revenue', 'mean'),
    avg_basket_value=('average_basket_value', 'mean')
).reset_index()

display(competitor_per_store)

# COMMAND ----------

# MAGIC %md
# MAGIC - We may be seeing a situation where stores with nearby competitors have slightly lower customer spending, but not necessarily lower transaction activity per store
# MAGIC The comparison per store reveals that:
# MAGIC
# MAGIC - Stores without nearby competitors generate higher combined revenue and transactions, but this group also contains more stores (30 compared with 12).
# MAGIC - When comparing average performance per store, stores with nearby competitors record approximately 1,717 transactions compared with 1,458 for stores without nearby competitors.
# MAGIC - Stores with nearby competitors also generate higher average revenue per store (approximately R458,338 compared with R406,535).
# MAGIC - However, their average basket value is lower (R266.07 compared with R278.58).
# MAGIC
# MAGIC **Interpretation:**
# MAGIC
# MAGIC The findings do not suggest that nearby competitor presence is associated with weaker store performance in terms of transaction volume or revenue. In fact, stores with nearby competitors record higher average transactions and revenue per store.
# MAGIC
# MAGIC However, their lower average basket value suggests that customer spending per transaction may be weaker.
# MAGIC
# MAGIC This indicates that competitor presence alone does not explain differences in store performance. Other factors, including store size, format and customer composition, may contribute to the observed differences.

# COMMAND ----------

# DBTITLE 1,Compare competitor presence with each store format
# Compare competitor presence within each store format (group by)

format_competitor = competitor_performance.merge(
    stores[['store_id', 'store_format']],
    on='store_id',
    how='left'
).groupby(
    ['store_format', 'has_nearby_competitor']
).agg(
    num_stores=('store_id', 'nunique'),
    avg_transactions=('total_transactions', 'mean'),
    avg_revenue=('total_revenue', 'mean'),
    avg_basket_value=('average_basket_value', 'mean')
).reset_index()

display(format_competitor)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations of comparing similar store formats:**
# MAGIC
# MAGIC A. Express stores
# MAGIC - Stores without nearby competitors have slightly more transactions
# MAGIC - They also generate more average revenue
# MAGIC - Their average basket value is higher by approximately R18.63
# MAGIC This suggests that competing Express stores experience slightly weaker performance in both transaction activity and customer spending
# MAGIC
# MAGIC B. Large stores
# MAGIC - Stores with nearby competitors actually record slightly more transactions
# MAGIC - However, their average revenue is lower
# MAGIC - Their average basket value is also lower by approximately R11.49
# MAGIC This is interesting because higher transaction activity does not necessarily translate into higher revenue when average customer spending is lower
# MAGIC
# MAGIC C. Medium stores
# MAGIC - Stores without nearby competitors record slightly more transactions.
# MAGIC - They generate higher average revenue.
# MAGIC - Their average basket value is approximately R11.77 higher.
# MAGIC
# MAGIC The pattern is similar to Express stores.
# MAGIC We have evidence that stores with nearby competitors have lower average basket values across all three store formats.
# MAGIC
# MAGIC What can be derived:
# MAGIC Customers could possibly be splitting their spending between FreshMart and competing retailers, and that could mean that they will buy some items from either retailers and that can affect basket size, also depending on the variety of items they buy in each store. They could also be buying more of cheaper items from competing retailers resulting in buying few items from FreshMart  especially if there is product preference or availability concerns. Spending less per shopping trip could be very well linked to type of trip they take. 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.3 Provincial Performance
# MAGIC Understanding whether performance differs geographically.
# MAGIC
# MAGIC I'll investigate two things:
# MAGIC
# MAGIC 1. Transaction and revenue performance
# MAGIC - Which provinces generate the most revenue?
# MAGIC - Which provinces have the highest transaction volumes?
# MAGIC - Does higher transaction volume translate into higher revenue?
# MAGIC 2. Customer spending behaviour
# MAGIC - Which provinces have the highest average basket value?
# MAGIC - Which provinces have the highest average basket size?
# MAGIC - Are there provinces with many transactions but relatively low customer spending?

# COMMAND ----------

# DBTITLE 1,Aggregate data
# Create kpis for province performance investigation
province_performance = (
    retail_data.groupby('province')
    .agg(
        total_transactions=('transaction_id', 'nunique'),
        total_revenue=('basket_value_zar', 'sum')
    )
    .reset_index()
    .sort_values(by='total_revenue', ascending=False)
)

display(province_performance)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - Which provinces generate the most revenue?
# MAGIC > - Gauteng generates the most sample revenue at R8,435,837.16, followed by Western Cape at R5,830,774.67, and lastly KwaZulu-Natal at R3,429,502.17.
# MAGIC - Which provinces have the highest transaction volumes?
# MAGIC > - The provinces rank the same way with total transactions volume, with Gauteng having the highest transactions at 30,759, Western Cape at 21,233 and KwaZulu-Nata; at 12,338
# MAGIC - Does higher transaction volume translate into higher revenue?
# MAGIC > - In this case, higher total transaction volume translates to higher total revenue, but this does not necessarily mean that customers in Gauteng spend more individually than customers in other provinces. For example, Gauteng could generate more revenue simply because it has more stores and therefore more transactions, and that can be investigated or proved by investigating the number of stores in each province and their characteristics as investigated in the cells above. So we need to seperate transaction volume effect from customer spending behaviour. 

# COMMAND ----------

# Calculate average basket value and size per province
province_basket = (
    retail_data.groupby('province')
    .agg(
        total_units=('num_items', 'sum'),
        total_transactions=('transaction_id', 'nunique'),
        total_revenue=('basket_value_zar', 'sum')
    )
    .reset_index()
)

province_basket['average_basket_size'] = (
    province_basket['total_units'] /
    province_basket['total_transactions']
)

province_basket['average_basket_value'] = (
    province_basket['total_revenue'] /
    province_basket['total_transactions']
)

display(province_basket)

# COMMAND ----------

# Calculate the percentage of total units and transactions per province

province_basket['pct_of_total_units'] = (
    province_basket['total_units'] /
    province_basket['total_units'].sum() * 100
).round(2)

province_basket['pct_of_total_transactions'] = (
    province_basket['total_transactions'] /
    province_basket['total_transactions'].sum() * 100
).round(2)

display(province_basket[
    ['province', 'total_units', 'pct_of_total_units',
     'total_transactions', 'pct_of_total_transactions']
])

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Does Gauteng still lead when we look at average basket value?
# MAGIC > - KwaZulu-Natal takes the lead when we look at average basket value at R277.96, followed by Western Cape at R274.61 and then Gauteng that slighlty short from Western Cape with 0.36 cents at R274.25
# MAGIC - Which province has customers buying the most items per transaction?
# MAGIC > - KwaZulu-Natal also leads the average basket size with 13.57, Western Cape follows at 13.46 and then Gauteng at 13,38. There is actually a slight difference between the the average number of items customers buy per transaction between the three provinces.
# MAGIC - Could a province with fewer transactions actually have stronger customer spending?
# MAGIC > - As seen from the previous investigation, KwaZulu-Natal had the lowest transaction volume and revenue, and this investigation proves that a province with fewer transactions could actually have a stronger customer spending. KZN has only 12338 transactions which is 19.18% of the total transactions and has also sold fewer units at that, also making up 19.36% of the total units sold.
# MAGIC
# MAGIC **Summary Provincial Performance Observations:**
# MAGIC - Gauteng generates the highest total revenue (R8.44 million) and transaction volume (30,759), making it the strongest provincial contributor in overall retail activity.
# MAGIC - KwaZulu-Natal records the highest average basket value (R277.96) and average basket size (13.58), despite having the lowest transaction volume.
# MAGIC - Western Cape ranks second in overall revenue and transaction activity, while its average basket metrics are relatively close to those of the other provinces.
# MAGIC - The findings demonstrate that higher transaction volumes do not necessarily translate into stronger individual customer spending. Gauteng leads in total revenue, whereas KwaZulu-Natal leads marginally in average basket value and size.

# COMMAND ----------

# MAGIC %md
# MAGIC ###4.4 Performance Concentration
# MAGIC -  The objective is to identify where FreshMart's weaker performance is concentrated

# COMMAND ----------

# MAGIC %md
# MAGIC #######4.4.1 Identify the lowest-performing stores
# MAGIC - Which five stores generate the lowest revenue?
# MAGIC - Do they also have fewer transactions?
# MAGIC - Are their average basket values particularly low?

# COMMAND ----------

# Identify the 5 lowest revenue-generating stores

lowest_stores = store_performance.sort_values(
    by='total_revenue',
    ascending=True
).head(5)

display(lowest_stores)

# COMMAND ----------

# Calculate the single average basket value across all stores

overall_average_basket_value = retail_data['basket_value_zar'].mean()

print(f"Overall average basket value across all stores: R{overall_average_basket_value:,.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC - Which five stores generate the lowest revenue?
# MAGIC > - Stores ST1035, ST1033, ST1005, ST1003, and ST1037 generate the lowest total revenue, the least being the first.
# MAGIC - Do they also have fewer transactions?
# MAGIC > - These stores also have the fewest transactions that are less than 1000
# MAGIC - Are their average basket values particularly low
# MAGIC > - Their average baskets values are not really far from the overall average basket value of R275.08. For example, ST1005, has a slightly above-average basket value at R276.73
# MAGIC
# MAGIC In the context of the entire business, the combined revenue of these 5 stores is approximately R1.06 million, against total revenue of R17.70 million, that is 5.96% overall contribution. This suggests that these five stores contribute a smaller share of revenue than their share of the total store count. However, store format and floor area could explain some of that difference.

# COMMAND ----------

# MAGIC %md
# MAGIC #####4.5.2 Store format concentration per 5 lowest performing stores

# COMMAND ----------

display(store_format_performance)

# COMMAND ----------

# MAGIC %md
# MAGIC - Which format generates the lowest total revenue?
# MAGIC > - The format that generates the lowest total revenue is the Express store format as determined during the store format performance and we discovered that transaction volume and store size could be contributing factor
# MAGIC - Which format has the lowest average revenue per store?
# MAGIC > - The Express store still maintains the lowest average revenue store at R273.05
# MAGIC - Does the weakest format also have the lowest average basket value?
# MAGIC > - The weakest format by transaction volume, revenue and average basket size is the Express format, and it also has the lowest average basket value
# MAGIC
# MAGIC So, Express stores show weakness across both transaction activity and customer spending. However, we should be mindful that Express stores have only 10 locations compared with 14 Large and 18 Medium stores.

# COMMAND ----------

# Calculate average revenue per store to make the comparison fairer
store_format_performance['avg_revenue_per_store'] = (
    store_format_performance['total_revenue'] /
    store_format_performance['num_of_stores']
)

display(store_format_performance[
    ['store_format', 'avg_revenue_per_store']
])

# COMMAND ----------

# MAGIC %md
# MAGIC **Conclusion on store format comparison:**
# MAGIC
# MAGIC When accounting for the number of stores within each format, Express stores still generate the lowest average revenue per location at R221,581.15. This confirms that their weaker overall revenue is not solely a result of having fewer locations. Large stores generate the highest average revenue per location, followed by Medium stores. This suggests that store format and its associated operating capacity or customer activity may influence revenue performance

# COMMAND ----------

# MAGIC %md
# MAGIC #### Performance Concentration| Summary of performance findings
# MAGIC
# MAGIC **Observations:**
# MAGIC
# MAGIC - The weakest revenue performance is concentrated among a small group of individual stores, particularly ST1035, ST1033, ST1005, ST1003 and ST1037.
# MAGIC - At format level, Express stores consistently generate the lowest revenue, including the lowest average revenue per store. This suggests that their weaker performance is not simply explained by having fewer locations.
# MAGIC - KwaZulu-Natal has the lowest overall revenue and transaction volume among the three provinces. However, it records the highest average basket value and basket size, suggesting that its weaker overall contribution is more closely associated with transaction volume than customer spending per transaction.
# MAGIC - Store characteristics also provide useful context. Store floor area has a strong positive relationship with transaction volume and revenue, while store age has relatively weak negative relationships with these performance measures.
# MAGIC - Competitive presence is associated with differences in average basket value, but the relationship is not consistent enough to establish competition as the sole explanation for weaker performance.
# MAGIC
# MAGIC **Overall finding:**
# MAGIC
# MAGIC FreshMart's weaker performance is concentrated in specific stores, the Express format and KwaZulu-Natal. The findings suggest that transaction volume, store capacity and differences in customer spending behaviour all contribute to performance differences. These factors should be considered together rather than attributing the decline to a single cause.

# COMMAND ----------

# MAGIC %md
# MAGIC  ##5.Customer Behaviour and Mix Analysis
# MAGIC
# MAGIC  H

# COMMAND ----------

# MAGIC %md
# MAGIC ##5. Operational and Competitive Analysis
# MAGIC - Investigating whether product availability may be affecting basket behaviour.

# COMMAND ----------

# MAGIC %md
# MAGIC ######5.1 Stockouts Impact 
# MAGIC
# MAGIC - Join transactions to stockouts using store_id and transaction date.
# MAGIC - Compare affected store-days with unaffected store-days.
# MAGIC - Examine average basket value and number of items.
# MAGIC - Check whether patterns differ by weekday or weekend. Business question: Are customers potentially spending less or buying fewer items when products are unavailable?

# COMMAND ----------

# Check data types and date columns to ensure compatibility between transaction date and store id from transaction and stockouts table before joining

### Transactions table
print(transactions[['store_id', 'transaction_date']].dtypes)


# COMMAND ----------

### Stockouts
print(stockouts[['store_id', 'date']].dtypes)

# COMMAND ----------

# MAGIC %md
# MAGIC - both store_id and dates in both tables are compatible with the same datatypes in both, no need to convert any column

# COMMAND ----------

# Flag stockouts event as 1
stockouts['stockout_occurred'] = 1

# COMMAND ----------

# Aggregate multiple stockout events at one store on same date to one row per store-date 
stockout_daily = stockouts.groupby(
    ['store_id', 'date']
).agg(
    stockout_occurred=('stock_out_id', 'count')
).reset_index()

# COMMAND ----------

# Diaplay aggregated stockouts daily table
display(stockout_daily)

# COMMAND ----------

# MAGIC %md
# MAGIC - Aggregation resulted in one row per store-date, and `stockout_occurred` representing the number of stockout events recorded on that day

# COMMAND ----------

# DBTITLE 1,Joining
# Join stockouts to transactions
transactions_stockouts = transactions.merge(
    stockout_daily,
    left_on=['store_id', 'transaction_date'],
    right_on=['store_id', 'date'],
    how='left'
)

# COMMAND ----------

# Classify each transaction so that a transaction without a stockout will be flagged as 0
transactions_stockouts['stockout_occurred'] = (
    transactions_stockouts['stockout_occurred']
    .fillna(0)
    .astype(int)
)

# COMMAND ----------

# Validate join
print("Original transactions:", len(transactions))
print("Joined transactions:", len(transactions_stockouts))

transactions_stockouts['stockout_occurred'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - The join was successful and did not cause multiple transaction records or duplicates, the original transaction count is maintained in the joined transactions
# MAGIC - There are 63724 transactions without a matching stockouts record and 606 found with matching stockout events

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# DBTITLE 1,Compare basket performance
# Compare affected store-days with unaffected store-days and examine average basket value and size - Do transactions on stockout-affected store-days have lower basket values or fewer items than transactions on unaffected store-days?

stockout_impact = transactions_stockouts.groupby(
    'stockout_occurred'
).agg(
    transactions=('transaction_id', 'count'),
    avg_basket_value=('basket_value_zar', 'mean'),
    avg_items=('num_items', 'mean')
).reset_index()

stockout_impact

# COMMAND ----------

# Stockout impact on average basket value visualisation

plt.figure(figsize=(7, 5))

plt.bar(
    ['No Stockout', 'Stockout'],
    stockout_impact['avg_basket_value'],
    color=['#81C784', '#C62828']
)

plt.title('Stockout Impact on Average Basket Value')
plt.xlabel('Stockout Status')
plt.ylabel('Average Basket Value (R)')

for i, value in enumerate(stockout_impact['avg_basket_value']):
    plt.text(i, value, f'R{value:,.2f}', ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC
# MAGIC - Transaction that occur on stockout-affected (1) days have lower basket values and fewer items or basket sizes than transactions on unafffected store days (0);
# MAGIC > - On 1, the average basket value is R232.24 and the average items bought or basket size is 11.30, these are all below the overall average basket value and size of FreshMart stores,
# MAGIC > - On 0, the average basket value is R275.49 and the average basket size is 13.46, these values are well within the overall average basket performance
# MAGIC - These two transactions have a difference of R43.25 in transaction value which is 15.7% , and a difference of 2.17 in basket size which is 16.1%
# MAGIC - These findings suggest a possible association between stockout events and reduced basket performance. 

# COMMAND ----------

# DBTITLE 1,Compare stockout impact by trading day
# Check whether patterns differ by weekend. Are stockout-affected weekend transactions associated with smaller baskets than unaffected weekend transactions?

# Check values in day of week to seperate weekdays from weekends as stockouts occur on weekends for this business
transactions_stockouts['day_of_week'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC - Weekdays are Monday to Friday, and weekends are Saturday and Sunday, and the results show that most transactions happen during the weekend (which is our focal point in investigating the stockouts impact, and relevant for the weekend comparison), then Wednesday becomes the third most transactions events day and the rest of the weekdays follow per the results.

# COMMAND ----------

# DBTITLE 1,Feature Engineering
# Create a weekday/weekend classification - adding new column to joined dataframe
transactions_stockouts['day_type'] = transactions_stockouts['day_of_week'].apply(
    lambda day: 'Weekend' if day in ['Saturday', 'Sunday'] else 'Weekday'
)

# COMMAND ----------

# Verify engineering
transactions_stockouts['day_type'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC - Classification is correct 

# COMMAND ----------

# Compare stockout impact within each day type
stockout_day_impact = transactions_stockouts.groupby(
    ['day_type', 'stockout_occurred']
).agg(
    transactions=('transaction_id', 'count'),
    avg_basket_value=('basket_value_zar', 'mean'),
    avg_items=('num_items', 'mean')
).reset_index()

stockout_day_impact

# COMMAND ----------

# MAGIC %md
# MAGIC Does the lower basket value and item count remain visible when we compare transactions within the same type of trading day?
# MAGIC -The lower basket value and item count still remain visible when we compare transactions within the same type of trading day where stockouts have occured
# MAGIC - The weekend trading day not only has stockouts occurences but it also has no stockout events wherein 22,893 transactions happened without stockouts, the average basket value is R276.77 compared to R232.24 of stockouts weekend records, and the average items bought during a no stouckout weekend are 13.53 compared to the 11.30 of stockouts.
# MAGIC - The weekday trading day type has no stockouts records or events, it has a high total transaction count because it has five (5) days compared to the weekend (2 days only), however, the average basket value is R274.77 compared to a no stockouts weekend (R276.77) and the average items bought are slightly lesser too at 13.43 (compared to 13.53)
# MAGIC
# MAGIC All in all:
# MAGIC - Compared with unaffected weekend transactions, affected weekend transactions had approximately 15.7% lower basket values and 16.4% fewer items.
# MAGIC - No weekday stockout-affected transactions were recorded, so the comparison is limited to weekends.
# MAGIC - Interpretation: The results indicate an association between recorded stockout events and weaker basket performance on weekends. This warrants further investigation into product availability, stockout duration and affected categories.

# COMMAND ----------

# MAGIC %md
# MAGIC ########Examine the stockout events themselves.
# MAGIC
# MAGIC There are 119 recorded stockout events. Investigate:
# MAGIC - Which product categories experienced the most stockouts?
# MAGIC - How long were products unavailable?
# MAGIC - Are some stores experiencing more stockout events than others?
# MAGIC This will help the Head of Retail understand not just whether stockouts are associated with smaller baskets, but also where the operational problem may be occurring.

# COMMAND ----------

# DBTITLE 1,Investigate stockout events
# Investigate stockout frequency by product category - which product categories experienced the most stockouts?
stockout_category = stockouts.groupby('category').agg(
    stockout_events=('stock_out_id', 'count')
).reset_index()

stockout_category = stockout_category.sort_values(
    by='stockout_events',
    ascending=False
)

stockout_category

# COMMAND ----------

# MAGIC %md
# MAGIC Are stockout events concentrated in particular product categories, or are they spread relatively evenly across merchandise?
# MAGIC - Stockouts are concentrated in the Household Cleaning category with all 119 stockout events records relating to it.
# MAGIC - This suggests that the recorded stockout issue is concentrated in one merchandise category rather than being spread across different categories.
# MAGIC
# MAGIC For the Merchandising Lead, this raises questions about:
# MAGIC - Demand forecasting for household cleaning products,
# MAGIC - Replenishment frequency,
# MAGIC - Supplier reliability,
# MAGIC - Inventory levels and safety stock.

# COMMAND ----------

# DBTITLE 1,Investigate duration of stockouts
# See statistic summary of stockouts to determine duration
stockout_duration = stockouts['duration_hours'].describe()

stockout_duration

# COMMAND ----------

# MAGIC %md
# MAGIC Business question: Were these stockouts generally short-lived, or were products unavailable for extended periods?
# MAGIC - The average stockout duration is 7.59 hours,
# MAGIC - The minimum stockout duration is 5 hours,
# MAGIC - The maximum stockout duration is 10 hours
# MAGIC
# MAGIC **Observations – Stockout Duration**
# MAGIC
# MAGIC - The 119 recorded stockout events had an average duration of approximately 7.59 hours.
# MAGIC - The median duration was 8 hours, indicating that half of the recorded events lasted 8 hours or less.
# MAGIC - The shortest event lasted 5 hours, while the longest lasted 10 hours.
# MAGIC - The middle 50% of stockout durations ranged between 6 and 9 hours.
# MAGIC
# MAGIC **Interpretation:** 
# MAGIC - Stockout events were relatively concentrated within a 5–10-hour duration range, suggesting that product availability interruptions were sustained for several hours not just a few minutes. This highlights the importance of investigating replenishment and inventory management within the Household Cleaning category.

# COMMAND ----------

# DBTITLE 1,Stockout distribution by store location
# Check stockouts impact by store location - identify the stores with the highest number of events and examine their average stockout duration

stockout_store = stockouts.groupby('store_id').agg(
    stockout_events=('stock_out_id', 'count'),
    avg_duration=('duration_hours', 'mean')
).reset_index()

stockout_store = stockout_store.sort_values(
    by='stockout_events',
    ascending=False
)

stockout_store

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations – Stockout Distribution by Store**
# MAGIC
# MAGIC Business question: Are stockout problems concentrated in a few stores, or are they distributed across the chain?
# MAGIC - The six event counts all add up to 119, and all 119 recorded stockout events were concentrated across six stores out of the 42-store chain,
# MAGIC - The stores with the highest number of stockout events is ST1002 (24), followed closely by ST1006 (22) and ST1039 (21), then ST1024 (19), ST1041 (17), and lastly ST1040 (16)
# MAGIC - The average duration that stockouts last in these stores ranges from approximately 6.79 hours to 8.24 hours 
# MAGIC - The concentration of events suggests that stockout issues may be location-specific rather than widespread across the chain, making targeted operational investigation more appropriate than a chain-wide intervention.
# MAGIC
# MAGIC **Interpretation:** 
# MAGIC FreshMart should investigate inventory management and replenishment practices at the six affected stores, particularly ST1002, which recorded the highest number of stockout events.

# COMMAND ----------

# DBTITLE 1,Connect Stores to their characteristics
# Joining stores to stockout_store to examine effect by store format and province where store is located 
stockout_store_details = stockout_store.merge(
    stores[['store_id', 'store_format', 'province']],
    on='store_id',
    how='left'
)

stockout_store_details

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations – Stockout Distribution by Store Characteristics**
# MAGIC - All three store formats (Express, Medium and Large) are affected by the stockout events across these six affected store, however the amount of times that stockout events affect them differ and their location (province)
# MAGIC - Stockout events are highly concentrated in KwaZulu-Natal with a total of 54 events from two Medium format stores (17 and 16) and one Express store (21), followed by Gauteng with 46 total stockout events from one Express store(24) and one Large store (22), and then Western Cape with 19 stockout events from only one store format, Large.
# MAGIC
# MAGIC **Interpretation:** 
# MAGIC Stockout events are concentrated in six locations, with KwaZulu-Natal accounting for the largest share (45.4%). Since all store formats are represented, the issue does not appear exclusive to a particular format. Further investigation into store-level inventory and replenishment practices is warranted.

# COMMAND ----------

# Calculate the number of stores in each format across the entire chain
stores.groupby('store_format').agg(
    total_stores=('store_id', 'nunique')
)

# COMMAND ----------

# Calculate the number of stores in each province across the entire chain
stores.groupby('province').agg(
    total_stores=('store_id', 'nunique')
)

# COMMAND ----------

# DBTITLE 1,Contingency table store format x province
# Count store formats within each province
store_format_province = pd.crosstab(
    stores['province'],
    stores['store_format']
)

store_format_province

# COMMAND ----------

# DBTITLE 1,Calculate affected store formats proportion
# Identify stores with recorded stockouts
affected_stores = stockout_store['store_id'].unique()

# Flag affected stores
stores['stockout_affected'] = stores['store_id'].isin(affected_stores)

# Compare affected and total stores by province and format
stockout_exposure = stores.groupby(
    ['province', 'store_format']
).agg(
    total_stores=('store_id', 'nunique'),
    affected_stores=('stockout_affected', 'sum')
).reset_index()

stockout_exposure['affected_pct'] = (
    stockout_exposure['affected_stores'] /
    stockout_exposure['total_stores'] * 100
)

stockout_exposure

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations – Stockout Exposure by Province and Store Format**
# MAGIC - Gauteng Express and KwaZulu-Natal Medium stores recorded the highest affected-store proportions within their respective province-format combinations, both at 33.3%.
# MAGIC - KwaZulu-Natal has no Large store format.
# MAGIC - KwaZulu-Natal had the highest overall affected-store proportion by province, with 3 of its 11 stores experiencing stockout events.
# MAGIC - Stockout exposure was not restricted to one format or province, but it was spread across all three store formats and provinces.
# MAGIC - Several province-format combinations had no recorded stockout events.
# MAGIC
# MAGIC **Interpretation:**
# MAGIC  Stockout exposure appears concentrated in particular province-format combinations rather than being uniform across the retail network. Gauteng Express and KwaZulu-Natal Medium stores warrant further operational investigation. However, the small number of stores in some groups should be considered when interpreting these percentages.

# COMMAND ----------

# MAGIC %md
# MAGIC #####5.2 Competitive Impact
# MAGIC - Understanding whether the presence of nearby competitors, and the timing of their arrival, may be associated with changes in FreshMart's performance.
# MAGIC
# MAGIC  I have already compared stores with and without nearby competitors in Section 4. I found that competitor-present stores had lower average basket values, but higher average transactions and revenue per store, so I'll work on that to further investigate if competitor timing had an impact on FreshMart's performance.

# COMMAND ----------

# DBTITLE 1,Inspect columns
# Check relevant column data types
print(stores[['store_id', 'has_nearby_competitor',
              'competitor_open_date']].dtypes)


# COMMAND ----------

stores[['store_id', 'has_nearby_competitor',
        'competitor_open_date']].head(10)

# COMMAND ----------

# MAGIC %md
# MAGIC - `competitor_open_date` is already a datetime
# MAGIC - dates fall within 2025 transaction period.

# COMMAND ----------

# Inspect competitor date
print("Stores with nearby competitors:")
print(stores['has_nearby_competitor'].value_counts())

print("\nCompetitor opening dates:")
print(stores['competitor_open_date'].describe())

# COMMAND ----------

# MAGIC %md
# MAGIC - There are 12 out of 42 stores with nearby competitors
# MAGIC - The first competitor opning date was on 2025-08-01, and the last one was on 2025-10-15

# COMMAND ----------

# See the 12 stores with nearby competitor
stores.loc[
    stores['has_nearby_competitor'] == 'Yes',
    ['store_id', 'competitor_open_date']
].sort_values('competitor_open_date')


# COMMAND ----------

# MAGIC %md
# MAGIC - All competitor stores opened during 2025, this means  we may be able to compare performance before and after opening.

# COMMAND ----------

# DBTITLE 1,Prepare transaction data for comparison
# Create competitor stores and open date table
competitor_stores = stores.loc[
    stores['has_nearby_competitor'] == 'Yes',
    ['store_id', 'competitor_open_date']
]

competitor_stores.head()

# COMMAND ----------

# DBTITLE 1,Join to crate competitor_transactions
# Join competitor_stores to transactions
competitor_transactions = transactions.merge(
    competitor_stores,
    on='store_id',
    how='inner'
)

competitor_transactions.head()

# COMMAND ----------

# MAGIC %md
# MAGIC - Tables successfully joined

# COMMAND ----------

# MAGIC %md
# MAGIC ######## Create a before competitor and after competitor column

# COMMAND ----------

# Create comparison/ class columns - Before and After
competitor_transactions['competitor_period'] = np.where(
    competitor_transactions['transaction_date'] <
    competitor_transactions['competitor_open_date'],
    'Before',
    'After'
)

# COMMAND ----------

# Check classification
competitor_transactions['competitor_period'].value_counts()

# COMMAND ----------

# Competitor impact: Before vs After Visualisation

competitor_summary[
    ['avg_transactions', 'avg_basket_value', 'avg_items']
].plot(
    kind='bar',
    figsize=(9, 5),
    subplots=True,
    layout=(1, 3),
    legend=False,
    color='#2E7D32'
)

plt.suptitle('Average Monthly Performance Before and After Competitor Openings')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC - Transactions before competitors arrived was 14,263 and then dropped to 6,339
# MAGIC - However, we should consider the fact that the before value counts happened over a longer period of time compared to the after, they are recorded from January 2025, and the after from August 2025

# COMMAND ----------

# MAGIC %md
# MAGIC ####### Compare monthly performance

# COMMAND ----------


# Aggregate monthly performance for the 12 competitor-present stores
competitor_monthly = (
    competitor_transactions
    .assign(month=competitor_transactions['transaction_date'].dt.to_period('M'))
    .groupby(['store_id', 'month'])
    .agg(
        transactions=('transaction_id', 'nunique'),
        avg_basket_value=('basket_value_zar', 'mean'),
        avg_items=('num_items', 'mean'),
        competitor_open_date=('competitor_open_date', 'first')
    )
    .reset_index()
)

# Get the beginning and end of each month
competitor_monthly['month_start'] = competitor_monthly['month'].dt.to_timestamp()

competitor_monthly['month_end'] = (
    competitor_monthly['month_start'] + pd.offsets.MonthEnd(0)
)

# Classify complete months
competitor_monthly['period'] = np.where(
    competitor_monthly['month_end'] < competitor_monthly['competitor_open_date'],
    'Before',
    np.where(
        competitor_monthly['month_start'] >= competitor_monthly['competitor_open_date'],
        'After',
        'Opening month'
    )
)

# COMMAND ----------

# Display classification
competitor_monthly['period'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC ####### Did FreshMart stores experience changes in transaction volume and customer spending after nearby competitors opened?
# MAGIC

# COMMAND ----------

# Compare monthly average performance before and after
competitor_comparison = competitor_monthly[
    competitor_monthly['period'].isin(['Before', 'After'])
].groupby(['store_id', 'period']).agg(
    avg_monthly_transactions=('transactions', 'mean'),
    avg_basket_value=('avg_basket_value', 'mean'),
    avg_items=('avg_items', 'mean')
).reset_index()

competitor_comparison.head()

# COMMAND ----------

# Summarise results across stores
competitor_summary = competitor_comparison.groupby('period').agg(
    avg_transactions=('avg_monthly_transactions', 'mean'),
    avg_basket_value=('avg_basket_value', 'mean'),
    avg_items=('avg_items', 'mean')
).round(2)

competitor_summary

# COMMAND ----------

# Calculate percentage change from Before to After
before = competitor_summary.loc['Before']
after = competitor_summary.loc['After']

pct_change = ((after - before) / before * 100).round(2)

pct_change = pct_change.to_frame(name='pct_change (%)').T
pct_change


# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Average monthly transactions increased from 138.85 before competitor openings to 155.02 afterwards, representing an increase of approximately 11.65%.
# MAGIC - Average basket value declined by approximately 21.23%, from R285.91 to R225.21.
# MAGIC - Average items purchased per transaction also declined by approximately 23.13%, from 14.01 to 10.77.
# MAGIC - These findings suggest that transaction activity increased while customer spending and basket sizes weakened after nearby competitors opened.
# MAGIC
# MAGIC **Conclusion:** 
# MAGIC There is an observed association between competitor openings and weaker basket performance. Further investigation would be needed to establish whether competition contributed to this change.

# COMMAND ----------

# DBTITLE 1,# Compare performance pattern per store
# Compare average monthly performance before and after competitors opened
store_competitor_comparison = competitor_comparison.groupby(
    ['store_id', 'period']
).agg(
    avg_transactions=('avg_monthly_transactions', 'mean'),
    avg_basket_value=('avg_basket_value', 'mean'),
    avg_items=('avg_items', 'mean')
).round(2).reset_index()

store_competitor_comparison

# COMMAND ----------

# MAGIC %md
# MAGIC **Final Observations of 5.2:**
# MAGIC
# MAGIC **Store-level comparison:**
# MAGIC - All 12 stores experienced an increase in average monthly transactions after nearby competitors opened.
# MAGIC - All 12 stores experienced a decline in average basket value.
# MAGIC - All 12 stores also recorded fewer items purchased per transaction.
# MAGIC - This consistent pattern reinforces the observed association between competitor openings and weaker basket performance.
# MAGIC
# MAGIC **Overall conclusion:**
# MAGIC
# MAGIC The competitor analysis reveals an interesting pattern: transaction activity increased after nearby competitors opened, while average customer spending and basket sizes declined. This suggests that FreshMart's challenge may not simply be attracting transactions, but retaining customer spending within each transaction.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Customer Behaviour and Mix Analysis.
# MAGIC - The aim is to understand whether changes in customer composition or purchasing behaviour help explain why FreshMart is recording weaker basket performance.

# COMMAND ----------

# MAGIC %md
# MAGIC ##### 6.1 Loyalty vs Non-Loyalty Behaviour
# MAGIC I already established that:
# MAGIC - Missing `customer_id` values correspond with customers who are not loyalty members,
# MAGIC - These missing IDs are meaningful and should not be imputed,
# MAGIC - I will therefore use `is_loyalty_member` to distinguish the two groups

# COMMAND ----------

# DBTITLE 1,Compare purchasing behaviour
# Compare loyalty and non-loyalty purchasing behaviour
loyalty_comparison = transactions.groupby('is_loyalty_member').agg(
    transactions=('transaction_id', 'count'),
    total_revenue=('basket_value_zar', 'sum'),
    avg_basket_value=('basket_value_zar', 'mean'),
    avg_items=('num_items', 'mean')
).round(2)

loyalty_comparison

# COMMAND ----------

# Loyalty vs non-loyalty average basket value visualisation

plt.figure(figsize=(7, 5))

plt.bar(
    loyalty_comparison.index,
    loyalty_comparison['avg_basket_value'],
    color=['#A5D6A7', '#1B5E20']
)

plt.title('Average Basket Value: Loyalty vs Non-Loyalty')
plt.xlabel('Membership Status')
plt.ylabel('Average Basket Value (R)')

for i, value in enumerate(loyalty_comparison['avg_basket_value']):
    plt.text(i, value, f'R{value:,.2f}', ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - The non-loyalty group accounts for more transaction volume (35,674) compared to the loyalty group (28,656); that is, non-loyalty transactions account for 55.4% of total transaction volume, compared with 44.6% for loyalty members.
# MAGIC - The non-loyalty group also contributes more sample revenue (R9,267,823.80) compared to the loyalty group (R8,428,290.20)
# MAGIC - However, the non-loyalty group spends less per transaction (R259.79) and buys lesser items per transaction (12.66) compared to the loyalty group that spends approximately R294.12 per transaction and has an average basket size of 14.43
# MAGIC - This indicates a difference in purchasing behaviour between the two groups, with loyalty members demonstrating stronger average basket performance.
# MAGIC Conclusion: FreshMart's non-loyalty segment represents a substantial share of transactions but has lower average spending and basket size. This may be an opportunity to improve customer engagement and encourage larger purchases.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Customer spending segments
# Create Transaction Spending Segmentation

# Calculate spending thresholds
low_limit = transactions['basket_value_zar'].quantile(0.33)
high_limit = transactions['basket_value_zar'].quantile(0.67)

print("Low spending limit:", round(low_limit, 2))
print("High spending limit:", round(high_limit, 2))

# COMMAND ----------

# MAGIC %md
# MAGIC **Interpretation:**
# MAGIC - Low spending = R124.40 or below
# MAGIC - Medium = Above R124.40 up to R379.19
# MAGIC - High spending	= Above R379.19

# COMMAND ----------

# Assign each transaction a spending segment - Classify transactions into spending segments
transactions['spending_segment'] = np.where(
    transactions['basket_value_zar'] <= low_limit, 'Low',
    np.where(
        transactions['basket_value_zar'] <= high_limit,
        'Medium',
        'High'
    )
)

# Count transactions in each segment
transactions['spending_segment'].value_counts()

# COMMAND ----------

# DBTITLE 1,Calculate revenue contribution by segment
# Compare spending behaviour across segments - calculate revenue and average basket value by segment
segment_summary = transactions.groupby('spending_segment').agg(
    transactions=('transaction_id', 'count'),
    total_revenue=('basket_value_zar', 'sum'),
    avg_basket_value=('basket_value_zar', 'mean'),
    avg_items=('num_items', 'mean')
).round(2)

segment_summary

# COMMAND ----------

# Revenue contribution by spending segment visualisation

segment_revenue = segment_summary.sort_values(
    'revenue_contribution_pct'
)

plt.figure(figsize=(8, 5))

plt.barh(
    segment_revenue.index,
    segment_revenue['revenue_contribution_pct'],
    color='#2E7D32'
)

plt.title('Revenue Contribution by Spending Segment')
plt.xlabel('Revenue Contribution (%)')
plt.ylabel('Spending Segment')

for i, value in enumerate(segment_revenue['revenue_contribution_pct']):
    plt.text(value, i, f' {value:.2f}%')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Obervations:**
# MAGIC - Transaction volumes are almost evenly distributed. Each segment accounts for roughly one-third of transactions.
# MAGIC - Revenue contribution is very different. High-spending transactions generate substantially more revenue despite having approximately the same number of transactions as the other groups.
# MAGIC - Basket size differs considerably. High-spending transactions contain an average of 23.73 items, compared with only 3.16 for low-spending transactions.
# MAGIC - Low-spending transactions contribute less revenue (R1,533,395.26) and has the lowest basket value (R72.23) 
# MAGIC
# MAGIC This suggests that transaction volume alone does not explain revenue performance. The amount customers spend per visit and the number of items purchased matter considerably.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Calculate revenue percentage
# Calculate each segment's percentage contribution to revenue
segment_summary['revenue_contribution_pct'] = (
    segment_summary['total_revenue'] /
    segment_summary['total_revenue'].sum()
) * 100

segment_summary.round(2)

# COMMAND ----------

# Visualise the revenue contribution of each spending segment as a pie chart
plt.figure(figsize=(6, 6))

plt.pie(
    segment_summary['total_revenue'],
    labels=segment_summary.index,
    autopct='%1.2f%%',
    startangle=90,
    colors=['#66b3ff', '#99ff99', '#ff9999'],
    explode=(0, 0, 0.05)
)

plt.title('Revenue Contribution by Spending Segment', fontsize=14, fontweight='bold')
plt.axis('equal')
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Business interpretation:**
# MAGIC - High-spending transactions represent approximately one-third of transactions but contribute 59.33% of revenue.
# MAGIC - Medium-spending transactions contribute 32.01%.
# MAGIC - Low-spending transactions also represent approximately one-third of transactions, but contribute only 8.67% of revenue.
# MAGIC
# MAGIC This reinforces an important distinction: FreshMart can maintain transaction activity while generating relatively little revenue from a significant proportion of transactions.

# COMMAND ----------

# Check whether the spending segments differ by loyalty membership
pd.crosstab(
    transactions['spending_segment'],
    transactions['is_loyalty_member'],
    normalize='index'
).mul(100).round(2)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC - High spending: Almost an even split between loyalty and non-loyalty transactions.
# MAGIC - Medium spending: Non-loyalty transactions make up a slightly larger proportion.
# MAGIC - Low spending: Non-loyalty transactions account for 61.19%, the largest difference between the two membership groups.
# MAGIC
# MAGIC This supports the earlier observation that non-loyalty transactions tend to have lower average basket values and fewer items, and suggests that loyalty membership is associated with basket spending patterns, but is not the sole determinant of transaction value.

# COMMAND ----------

# MAGIC %md
# MAGIC - Transaction spending segmentation.
# MAGIC - Revenue contribution by spending segment.
# MAGIC - Average basket value and items per segment.
# MAGIC - Loyalty versus non-loyalty spending.
# MAGIC - Loyalty distribution across spending segments

# COMMAND ----------

# MAGIC %md
# MAGIC ######## Check whether spending behaviour differs across Express, Medium and Large stores

# COMMAND ----------

# Add store format to each transaction - Join stores to transactions
customer_store = transactions.merge(
    stores[['store_id', 'store_format']],
    on='store_id',
    how='left'
)

customer_store.head()

# COMMAND ----------

# MAGIC %md
# MAGIC - After join, each transaction has its corresponding store_format

# COMMAND ----------

# Compare spending segments across store formats - calculate the percentage of low-, medium- and high-spending transactions within each store format
pd.crosstab(
    customer_store['store_format'],
    customer_store['spending_segment'],
    normalize='index'
).mul(100).round(2)

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC - Express has the highest proportion of low-spending transactions, at 33.38%,
# MAGIC - Large stores have the highest proportion of medium-spending transactions, at 34.31%,
# MAGIC - Medium stores have the highest proportion of high-spending transactions, at 33.39%.
# MAGIC However, these differences are very small.
# MAGIC
# MAGIC **Conclusion:**
# MAGIC - Store format does not appear to be a major differentiator of transaction spending segments. Low-, medium- and high-spending transactions are distributed relatively evenly across all three formats. This suggests that the lower-spending transaction pattern is not exclusive to Express stores.
# MAGIC - Spending segment distribution is relatively consistent across Express, Medium and Large stores. Each format records approximately one-third of transactions in each spending category. This suggests that transaction spending patterns are broadly similar across store formats, and that store format alone does not explain the differences in customer spending.

# COMMAND ----------

# MAGIC %md
# MAGIC # 7. Hypothesis Evaluation and Root Causes
# MAGIC
# MAGIC This section brings together findings from the overall performance, 
# MAGIC store performance, competition, stockout and customer behaviour 
# MAGIC investigations to evaluate the possible factors contributing to 
# MAGIC FreshMart's sales performance.
# MAGIC
# MAGIC The aim is to distinguish between explanations supported by the 
# MAGIC available data, those that are partially supported, and those that 
# MAGIC cannot be verified.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.1 Consolidation of findings from previous investigations to evaluate possible factors contributing to FreshMart's sales performance.
# MAGIC
# MAGIC | Hypothesis | Evidence | Assessment |
# MAGIC |---|---|---|
# MAGIC | Customer spending behaviour affects revenue performance. | High-spending transactions contribute 59.33% of revenue, while low-spending transactions contribute 8.67%. | Supported |
# MAGIC | Loyalty membership is associated with stronger spending. | Loyalty transactions have a higher average basket value and average number of items. | Supported |
# MAGIC | Competition may influence customer spending. | Stores with nearby competitors have lower average basket values across all three store formats. | Partially supported |
# MAGIC | Stockouts may affect sales opportunities. | 119 stockout events were identified, with all events occurring on weekends. | Partially supported |
# MAGIC | Store format explains differences in spending behaviour. | Spending-segment distributions are relatively similar across store formats. | Not strongly supported |
# MAGIC | Increased footfall should translate into increased transactions. | Footfall is not included in the available dataset. | Cannot verify |
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 1: Customer Spending Patterns and Revenue Performance - Customer spending composition
# MAGIC
# MAGIC **Hypothesis:** Customer spending patterns contribute to FreshMart's revenue performance.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Low-spending transactions: 21,229 transactions, generating R1,533,395.26 (8.67% of revenue).
# MAGIC - Medium-spending transactions: 21,874 transactions, generating R5,663,869.50 (32.01% of revenue).
# MAGIC - High-spending transactions: 21,227 transactions, generating R10,498,849.24 (59.33% of revenue).
# MAGIC - Although the three groups have roughly similar transaction counts, their revenue contributions differ significantly.
# MAGIC
# MAGIC **Assessment: Supported.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC The analysis shows that FreshMart's revenue is heavily dependent on high-value transactions. High-spending transactions contribute approximately 59.33% of revenue although they account for one-third of the analysed transactions, while low-spending transactions contribute only 8.67% of revenue for a similar number of transaction. This demonstrates that transaction value is an important contributor to overall revenue performance.
# MAGIC
# MAGIC **Limitation:**
# MAGIC The spending segments were created using transaction-value percentiles, which naturally produce groups of roughly similar size. Therefore, the analysis does not establish whether the proportion of low-spending customers has increased over time. Also, these are transaction-level segments rather than unique customer segments.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 2: Loyalty Membership and Customer Spending
# MAGIC
# MAGIC **Hypothesis:** Loyalty members contribute stronger customer spending than non-loyalty members.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Loyalty customers have an average basket value of R294.12 compared to R259.79 for non-loyalty customers.
# MAGIC - Loyalty customers purchase an average of 14.43 items per transaction compared to 12.66 for non-loyalty customers.
# MAGIC - Non-loyalty customers generate higher total revenue because they account for more transactions.
# MAGIC
# MAGIC **Assessment: Supported as an association.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC
# MAGIC Loyalty members demonstrate higher spending per transaction and purchase more items on average. However, non-loyalty customers remain an important revenue contributor due to their larger transaction volume. This suggests an opportunity to encourage loyalty participation while retaining and engaging non-loyalty customers.
# MAGIC
# MAGIC **Limitation:** The analysis identifies an association and does not establish that loyalty membership directly causes higher spending.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 3: Competitive Pressure and Customer Spending
# MAGIC
# MAGIC **Hypothesis:** Nearby competitor openings may influence FreshMart's transaction activity and customer spending.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Average monthly transactions increased by approximately 11.65% after competitor openings.
# MAGIC - Average basket value declined by approximately 21.23%.
# MAGIC - Average items purchased declined by approximately 23.13%.
# MAGIC - All 12 competitor-present stores experienced increased average monthly transactions but declining average basket values and item counts.
# MAGIC
# MAGIC **Assessment: Partially supported.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC
# MAGIC The findings indicate that competitor openings are associated with increased transaction activity but weaker basket performance. This suggests that although customers continue visiting FreshMart, their average spending and purchasing volumes may be declining.
# MAGIC
# MAGIC **Limitation:**
# MAGIC
# MAGIC The before-and-after comparison does not establish causation. Seasonality, changing customer preferences and other store-level factors may also contribute to the observed differences. A comparison with unaffected stores would strengthen the investigation.
# MAGIC
# MAGIC **Business implication**
# MAGIC Management should investigate how FreshMart can protect basket value through:
# MAGIC - Competitive pricing on key products
# MAGIC - Product availability and assortment
# MAGIC - Promotions that encourage complementary purchases
# MAGIC - Monitoring basket value and items per transaction at competitor-exposed stores.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 4: Product Availability and Customer Spending
# MAGIC
# MAGIC **Hypothesis:** Stockouts may negatively affect customer purchasing behaviour and sales performance.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Transactions on weekends with recorded stockouts had an average basket value of R232.24, compared with R276.77 for weekends without recorded stockouts.
# MAGIC - Average items per transaction were 11.30 during stockout periods, compared with 13.53 when no stockout was recorded.
# MAGIC - This represents approximately 15.7% lower basket value and 16.4% fewer items in the affected transactions.
# MAGIC - All 119 recorded stockout events occurred in the Household Cleaning category.
# MAGIC - These events were concentrated in six stores, with average stockout duration of 7.59 hours.
# MAGIC
# MAGIC **Assessment: Partially supported.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC The findings suggest that stockouts are associated with lower basket values and fewer items purchased. Customers shopping at affected stores on stockout days spent less per transaction and purchased fewer items on average. Product availability may therefore be contributing to weaker basket performance, particularly at the affected stores.
# MAGIC
# MAGIC **Limitation:**
# MAGIC The analysis does not prove that stockouts caused the lower spending. It compares transactions on affected and unaffected store-days; it does not confirm that customers intended to purchase the unavailable products or that stockouts directly caused lost sales.
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 5: Store Format and Spending Behaviour
# MAGIC
# MAGIC **Hypothesis:** Store format influences customer spending behaviour and transaction performance.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Spending mix: The distribution of low-, medium- and high-spending transactions was relatively similar across Express, Large and Medium stores.
# MAGIC - Medium stores recorded the highest average basket value at R276.69, followed by Large at R274.34 and Express at R273.05.
# MAGIC - Large stores generated the highest total revenue and transaction volume.
# MAGIC - Express stores recorded the lowest overall revenue and transaction volume.
# MAGIC
# MAGIC **Assessment: Not strongly supported.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC Store formats demonstrate differences in overall transaction volumes and revenue, while average basket values and spending-segment distributions are relatively similar. This suggests that store format may influence overall sales performance more than the spending composition of individual transactions.
# MAGIC
# MAGIC **Limitation:**
# MAGIC The analysis does not establish that store format directly causes differences in performance, so there is limited evidence hat format influences didtribution of spending segments, while other performance measures do differ. Store size, location, customer traffic and other factors may also contribute.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Hypothesis 6: Footfall and Transaction Performance
# MAGIC
# MAGIC **Hypothesis:** Increased customer footfall should translate into increased transactions and revenue.
# MAGIC
# MAGIC **Evidence:**
# MAGIC - Management reported a 6% increase in footfall.
# MAGIC - The available dataset contains transaction records but no footfall measurements.
# MAGIC - We can analyse transaction data (volume and revenue), but transaction data alone cannot establish how many customers entered the stores or how many visitors converted into purchases, a persn entering the store does not necessarily make a purchase.
# MAGIC
# MAGIC
# MAGIC **Assessment: Cannot be verified with the available data.**
# MAGIC
# MAGIC **Interpretation:**
# MAGIC Although management reported increased footfall, the available dataset does not provide sufficient evidence to verify this claim or determine whether increased store visits translated into completed purchases. Transaction data alone cannot measure the proportion of visitors who made a purchase.
# MAGIC
# MAGIC **Limitation:**
# MAGIC Footfall data and comparable historical transaction data (previous-year dataset) are required to investigate this relationship or hypothesis properly and calculate the store conversion rate. Where conversion rate = [(Number of transactions)/ (Footfall)] * 100
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ###7.2 Root Causes
# MAGIC - Underlying factors that may explain the finding. I have four (4) potential contributing factors: 
# MAGIC |Priority |	Potential root cause |	Main business concern |
# MAGIC |---|---|---|
# MAGIC |1 | Revenue concentration in high-value transactions | Lower-value baskets contribute relatively little revenue.|
# MAGIC |2 | Lower engagement among non-loyalty customers | A large share of transactions comes from customers with lower average basket values.|
# MAGIC |3 | Competitive pressure and product availability | Smaller baskets, lower spending and recorded stockouts.|
# MAGIC |4 | Location and customer demand differences | Store performance varies across locations and formats.|
# MAGIC
# MAGIC These are potential root causes, not confirmed explanations for the reported year-on-year decline. We lack 2024 transaction data and footfall measurements to establish that decline independently

# COMMAND ----------

# MAGIC %md
# MAGIC #### Root Cause 1: Revenue concentration in high-value transactions
# MAGIC
# MAGIC **Finding:** High-spending transactions contribute 59.33% of revenue, while low-spending transactions contribute only 8.67%.
# MAGIC
# MAGIC **Potential underlying issue:** FreshMart may not be maximising the value of lower-spending transactions and relies substantially on higher-value baskets to generate revenue.
# MAGIC
# MAGIC **Business implication:** If high-value customers reduce their spending, FreshMart could become vulnerable to revenue declines. At the same time, there is an opportunity to increase revenue from lower-spending transactions.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Root Cause 2: Lower engagement among non-loyalty customers
# MAGIC **Finding:**
# MAGIC - Non-loyalty customers account for 55.4% of transactions.
# MAGIC - Their average basket value is R259.79, compared with R294.12 for loyalty members.
# MAGIC - They purchase 12.66 items per transaction, compared with 14.43 for loyalty members.
# MAGIC
# MAGIC **Potential underlying issue:** FreshMart may not be converting enough non-loyalty shoppers into engaged, repeat loyalty customers.
# MAGIC
# MAGIC **Priority recommendation:** Introduce targeted loyalty enrolment campaigns, simple sign-up processes and membership benefits that encourage repeat visits and higher basket values.
# MAGIC
# MAGIC **Measures to monitor:**
# MAGIC - Loyalty enrolment rate.
# MAGIC - Percentage of transactions from loyalty members.
# MAGIC - Average basket value by membership status.
# MAGIC - Average items per transaction by membership status.
# MAGIC - Repeat purchase rate.

# COMMAND ----------

# MAGIC %md
# MAGIC ####Root Cause 3: Competitive pressure and product availability
# MAGIC **Finding:**
# MAGIC - All 12 competitor-present stores experienced lower average basket values and fewer items per transaction after competitor openings.
# MAGIC - Average monthly transactions increased by approximately 11.65%.
# MAGIC - FreshMart recorded 119 stockout events, averaging 7.59 hours in duration.
# MAGIC - All recorded stockouts involved Household Cleaning products.
# MAGIC
# MAGIC **Potential underlying issue:** FreshMart may be struggling to maintain product availability and competitive product offerings, potentially affecting customers' purchasing decisions and basket sizes.
# MAGIC
# MAGIC **Priority recommendations:**
# MAGIC - Improve demand forecasting and replenishment, particularly for Household Cleaning.
# MAGIC - Investigate the six stores experiencing stockouts and identify recurring supply issues.
# MAGIC - Review product assortment against local customer demand and competitor offerings.
# MAGIC - Conduct targeted price comparisons before introducing promotional campaigns.
# MAGIC - Monitor average basket value and items per transaction at competitor-present stores.
# MAGIC
# MAGIC **Measures to monitor:**
# MAGIC - Stockout frequency and duration.
# MAGIC - Product availability rate.
# MAGIC - Average basket value.
# MAGIC - Average items per transaction.
# MAGIC - Revenue and transaction trends at competitor-present stores.

# COMMAND ----------

# MAGIC %md
# MAGIC ####Root Cause 4: Store location, customer demand and operational differences
# MAGIC **Finding:**
# MAGIC - Store performance varies across provinces and individual locations.
# MAGIC - Gauteng generated the highest total revenue, while KwaZulu-Natal generated the lowest.
# MAGIC - KZN had the highest average basket value and basket size, despite having the lowest total revenue.
# MAGIC - Some store formats perform differently across locations.
# MAGIC - Five low-performing stores contributed approximately 5.96% of total revenue.
# MAGIC
# MAGIC **Potential underlying issue:**
# MAGIC
# MAGIC Differences in local customer demand, store location, competition and trading conditions may contribute to variations in store performance. Store format alone does not sufficiently explain these differences.
# MAGIC
# MAGIC **Priority recommendations:**
# MAGIC
# MAGIC 1. Investigate location and customer demand
# MAGIC - Compare customer purchasing patterns across provinces.
# MAGIC - Review local product preferences and demand.
# MAGIC - Assess competitor presence and local market conditions.
# MAGIC - Evaluate whether store assortment matches the needs of the surrounding community.
# MAGIC 2. Investigate store operations
# MAGIC - Review the six stores responsible for the 119 stockout events.
# MAGIC - Investigate replenishment practices for Household Cleaning.
# MAGIC - Monitor stockout frequency and duration.
# MAGIC
# MAGIC **Measures to monitor:**
# MAGIC - Revenue and transactions per store.
# MAGIC - Average basket value and basket size.
# MAGIC - Performance by province and store format.
# MAGIC - Stockout frequency and duration.
# MAGIC - Product availability by store.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Recommendations and Monitoring
# MAGIC Practical recommendations for FreshMart that answer the following questions:
# MAGIC 1. What should FreshMart do?
# MAGIC 2. Why should FreshMart do it?
# MAGIC 3. How will FreshMart measure whether it worked?

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1: Increase the value of lower-spending transactions
# MAGIC **_Priority 1_**
# MAGIC Why? High-spending transactions contribute 59.33% of revenue, while low-spending transactions contribute only 8.67%.
# MAGIC
# MAGIC **Recommended actions:**
# MAGIC - Introduce product bundles and complementary-product promotions.
# MAGIC - Offer minimum-spend rewards to encourage customers to add more items.
# MAGIC - Use targeted campaigns to encourage customers to purchase additional products.
# MAGIC - Protect high-value transactions through relevant loyalty rewards and personalised offers.
# MAGIC
# MAGIC **KPIs to monitor:**
# MAGIC - Average basket value (ABV).
# MAGIC - Average items per transaction.
# MAGIC - Revenue contribution by spending segment.
# MAGIC - Percentage of transactions in each spending segment.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2: Increase loyalty programme participation
# MAGIC **_Priority 2_**
# MAGIC Why? Loyalty transactions have a higher average basket value (R294.12) than non-loyalty transactions (R259.79).
# MAGIC
# MAGIC **Recommended actions:**
# MAGIC - Introduce loyalty enrolment campaigns at checkout.
# MAGIC - Simplify the registration process.
# MAGIC - Offer introductory membership benefits.
# MAGIC - Introduce rewards that encourage repeat purchases and increased basket values.
# MAGIC
# MAGIC **KPIs to monitor:**
# MAGIC - Loyalty enrolment rate.
# MAGIC - Percentage of transactions from loyalty members.
# MAGIC - Average basket value by membership status.
# MAGIC - Repeat purchase rate.

# COMMAND ----------

# MAGIC %md
# MAGIC ###3: Improve product availability and competitive positioning
# MAGIC **_Priority 3_**
# MAGIC Why? The analysis identified 119 stockout events, all involving Household Cleaning products, with an average duration of 7.59 hours. Competitor-present stores also experienced declining basket values after competitor openings.
# MAGIC
# MAGIC **Recommended actions:**
# MAGIC - Review demand forecasting and replenishment for Household Cleaning.
# MAGIC - Investigate the six stores experiencing stockouts.
# MAGIC - Improve product availability through more effective inventory monitoring.
# MAGIC - Review competitor pricing and product ranges.
# MAGIC - Introduce targeted promotions where pricing gaps are identified.
# MAGIC
# MAGIC **KPIs to monitor:**
# MAGIC - Number of stockout events.
# MAGIC - Average stockout duration.
# MAGIC - Product availability rate.
# MAGIC - Average basket value at competitor-present stores.
# MAGIC - Average items per transaction.

# COMMAND ----------

# MAGIC %md
# MAGIC ###4: Improve store-level performance through local market insights
# MAGIC **_Priority 4_**
# MAGIC Why? Store performance differs across provinces and locations. Similar store formats do not necessarily produce similar results in different locations.
# MAGIC
# MAGIC **Recommended actions:**
# MAGIC - Investigate local customer demand and purchasing patterns.
# MAGIC - Review product assortment according to local preferences.
# MAGIC - Assess competitor presence and trading conditions.
# MAGIC - Investigate the five lowest-performing stores individually.
# MAGIC - Compare stores of the same format across different provinces to identify performance gaps.
# MAGIC
# MAGIC **KPIs to monitor:**
# MAGIC - Revenue per store.
# MAGIC - Transactions per store.
# MAGIC - Average basket value by store.
# MAGIC - Revenue and transaction performance by province.
# MAGIC - Performance by store format.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Consolidation of Recommendations into a TABLE
# MAGIC
# MAGIC |Business objective | KPI | What improvement would indicate|
# MAGIC |---|---|---|
# MAGIC |Grow lower-value baskets |	Average basket value | Customers spend more per transaction.|
# MAGIC |Grow lower-value baskets |	Average items per transaction |	Customers purchase more items.|
# MAGIC |Improve loyalty participation | Loyalty transaction share | Greater participation in the programme.|
# MAGIC |Improve loyalty engagement | Repeat purchase rate | More customers return to shop.|
# MAGIC |Improve availability |	Stockout frequency and duration | Fewer and shorter stockouts.|
# MAGIC |Improve competitiveness | ABV at competitor-present stores| Basket performance stabilises or improves.|
# MAGIC |Improve store performance | Revenue per store| Better performance across locations.|

# COMMAND ----------

# MAGIC %md
# MAGIC ## Outline Additional Data required for this analysis
# MAGIC My analysis has revealed limitations that FreshMart should address before conducting a more complete investigation.
# MAGIC
# MAGIC |Additional data | Why it is needed |
# MAGIC |---|---|
# MAGIC |2024 transaction data|	Validate the reported year-on-year decline.|
# MAGIC |Footfall data|	Measure store conversion rates.|
# MAGIC |Inventory and stock-on-hand data| Understand stock availability and lost sales.|
# MAGIC |Competitor pricing and product data| Assess competitive positioning.|
# MAGIC |Promotion and discount data | Determine whether promotions influence basket size and spending.|
# MAGIC |Customer purchase history | Understand repeat purchasing and changes in customer behaviour.|
# MAGIC |Product profit margins | Evaluate whether promotions improve profitability.|
