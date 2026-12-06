
# --------------------------------------------------
# TELECOM SUBSCRIBER CHURN ANALYTICS
# BRONZE LAYER - RAW DATA INGESTION
# --------------------------------------------------

from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col

# Source Volume path
SOURCE_PATH = "/Volumes/telecom/telecom_schema/landing/"


# --------------------------------------------------
# FUNCTION 1: READ CSV USING AUTO LOADER
# --------------------------------------------------

def read_csv(file_name):

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )


# --------------------------------------------------
# FUNCTION 2: ADD BRONZE METADATA
# --------------------------------------------------

def add_bronze_metadata(df):

    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )


# --------------------------------------------------
# BRONZE TABLE 1: PLANS
# --------------------------------------------------

@dp.table(name="bronze_plans")
def bronze_plans():

    return add_bronze_metadata(
        read_csv("plans.csv")
    )


# --------------------------------------------------
# BRONZE TABLE 2: SUBSCRIBERS
# --------------------------------------------------

@dp.table(name="bronze_subscribers")
def bronze_subscribers():

    return add_bronze_metadata(
        read_csv("subscribers.csv")
    )


# --------------------------------------------------
# BRONZE TABLE 3: USAGE
# --------------------------------------------------

@dp.table(name="bronze_usage")
def bronze_usage():

    return add_bronze_metadata(
        read_csv("usage.csv")
    )


# --------------------------------------------------
# BRONZE TABLE 4: TICKETS
# --------------------------------------------------

@dp.table(name="bronze_tickets")
def bronze_tickets():

    return add_bronze_metadata(
        read_csv("tickets.csv")
    )



# ==================================================
# SILVER LAYER - SHARED HELPER FUNCTIONS
# ==================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# 1. Clean text columns by removing extra spaces

def clean_text(df, columns):

    for column_name in columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

    return df


# 2. Safely convert text columns into dates

def to_date_safe(df, columns):

    for column_name in columns:
        df = df.withColumn(
            column_name,
            F.expr(f"try_cast(`{column_name}` AS DATE)")
        )

    return df


# 3. Safely convert text columns into numbers

def to_number_safe(df, column_types):

    for column_name, data_type in column_types.items():
        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast(`{column_name}` AS {data_type})"
            )
        )

    return df


# 4. Add validation reasons and record status

def add_validation(df, rules):

    reason_array = F.array(*[
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ])

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(
            ";",
            F.filter(reason_array, lambda x: x.isNotNull())
        )
    )

    df = df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )

    return df


# 5. Detect duplicate business keys

def add_duplicate_rule(df, key_column):

    window_spec = Window.partitionBy(key_column)

    return df.withColumn(
        "duplicate_count",
        F.when(
            F.col(key_column).isNotNull() &
            (F.col(key_column) != ""),
            F.count("*").over(window_spec)
        ).otherwise(1)
    )


# 6. Add rejection timestamp

def add_rejection_metadata(df):

    return df.withColumn(
        "rejected_timestamp",
        F.current_timestamp()
    )


# 7. Create valid records table

def get_valid_records(df):

    return (
        df
        .filter(F.col("record_status") == "VALID")
        .drop(
            "validation_reason",
            "record_status",
            "duplicate_count"
        )
    )


# 8. Create rejected records table



# ==================================================
# HELPER FUNCTION - REJECTED RECORDS
# ==================================================

def get_rejected_records(df):

    return (
        df
        .filter(F.col("record_status") == "REJECTED")
        .drop(
            "duplicate_count",
            "duplicate_row_number"
        )
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )





# ==================================================
# SILVER TABLES - PLANS
# ==================================================

@dp.materialized_view(name="silver_plans_validated")
def silver_plans_validated():

    df = spark.read.table("bronze_plans")

    # Standardize text columns
    df = clean_text(
        df,
        ["plan_id", "plan_name", "plan_type"]
    )

    df = df.withColumn(
        "plan_name",
        F.initcap(F.col("plan_name"))
    )

    df = df.withColumn(
        "plan_type",
        F.upper(F.col("plan_type"))
    )

    # Convert numeric columns safely
    df = to_number_safe(
        df,
        {
            "monthly_fee": "DOUBLE",
            "data_limit_gb": "DOUBLE",
            "voice_limit_minutes": "INT",
            "contract_months": "INT"
        }
    )

    # Detect duplicate plan IDs
    window_spec = Window.partitionBy("plan_id")

    df = df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )

    df = df.withColumn(
        "duplicate_row_number",
        F.row_number().over(
            Window.partitionBy("plan_id").orderBy(
                F.col("plan_name").asc(),
                F.col("monthly_fee").asc()
            )
        )
    )

    # Apply validation rules
    rules = [
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("plan_name").isNotNull() &
            (F.col("plan_name") != ""),
            "MISSING_PLAN_NAME"
        ),
        (
            F.col("plan_type").isin("PREPAID", "POSTPAID"),
            "INVALID_PLAN_TYPE"
        ),
        (
            F.col("monthly_fee") > 0,
            "INVALID_MONTHLY_FEE"
        ),
        (
            F.col("data_limit_gb") > 0,
            "INVALID_DATA_LIMIT"
        ),
        (
            F.col("voice_limit_minutes") >= 0,
            "INVALID_VOICE_LIMIT"
        ),
        (
            F.col("contract_months") >= 0,
            "INVALID_CONTRACT_MONTHS"
        ),
        (
            F.col("duplicate_row_number") == 1,
            "DUPLICATE_PLAN_ID"
        )
    ]

    df = add_validation(df, rules)

    return df.drop(
        "duplicate_count",
        "duplicate_row_number"
    )


# ==================================================
# VALID PLANS ONLY
# ==================================================

@dp.materialized_view(name="silver_plans")
def silver_plans():

    return get_valid_records(
        spark.read.table("silver_plans_validated")
    )


# ==================================================
# REJECTED PLANS ONLY
# ==================================================

@dp.materialized_view(name="silver_plans_rejected")
def silver_plans_rejected():

    return get_rejected_records(
        spark.read.table("silver_plans_validated")
    )



# ==================================================
# SILVER TABLES - SUBSCRIBERS
# ==================================================

@dp.materialized_view(name="silver_subscribers_validated")
def silver_subscribers_validated():

    df = spark.read.table("bronze_subscribers")

    # Clean text columns
    df = clean_text(
        df,
        [
            "subscriber_id",
            "subscriber_name",
            "gender",
            "region",
            "plan_id",
            "subscriber_status",
            "churn_reason"
        ]
    )

    # Standardize text
    df = df.withColumn(
        "subscriber_name",
        F.initcap(F.col("subscriber_name"))
    )

    df = df.withColumn(
        "region",
        F.initcap(F.col("region"))
    )

    for c in ["gender", "subscriber_status", "churn_reason"]:
        df = df.withColumn(c, F.upper(F.col(c)))
    df = df.withColumn(
    "churn_reason",
    F.when(F.col("churn_reason") == "NETWORK_QUALITY", "NETWORK")
    .when(F.col("churn_reason") == "COMPETITOR_OFFER", "COMPETITOR")
    .when(F.col("churn_reason") == "POOR_SERVICE", "SERVICE")
    .otherwise(F.col("churn_reason"))
    )
    # Convert dates safely
    df = to_date_safe(
        df,
        ["activation_date", "churn_date"]
    )

    # Detect duplicate subscriber IDs
    df = add_duplicate_rule(df, "subscriber_id")

    # Validation rules
    rules = [
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("subscriber_name").isNotNull() &
            (F.col("subscriber_name") != ""),
            "MISSING_SUBSCRIBER_NAME"
        ),
        (
            F.col("gender").isin("MALE", "FEMALE", "OTHER"),
            "INVALID_GENDER"
        ),
        (
            F.col("region").isNotNull() &
            (F.col("region") != ""),
            "MISSING_REGION"
        ),
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("activation_date").isNotNull() &
            (F.col("activation_date") <= F.current_date()),
            "INVALID_ACTIVATION_DATE"
        ),
        (
            F.col("subscriber_status").isin("ACTIVE", "CHURNED"),
            "INVALID_SUBSCRIBER_STATUS"
        ),
        (
            (
                (F.col("subscriber_status") == "CHURNED") &
                F.col("churn_date").isNotNull() &
                (F.col("churn_date") >= F.col("activation_date"))
            ) |
            (
                (F.col("subscriber_status") == "ACTIVE") &
                F.col("churn_date").isNull()
            ),
            "CHURN_STATUS_MISMATCH"
        ),
        (
            F.coalesce(F.col("churn_reason"), F.lit("")).isin(
                "", "PRICE", "NETWORK", "COMPETITOR",
                "SERVICE", "RELOCATION"
            ),
            "INVALID_CHURN_REASON"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_SUBSCRIBER_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_subscribers")
def silver_subscribers():

    return get_valid_records(
        spark.read.table("silver_subscribers_validated")
    )


@dp.materialized_view(name="silver_subscribers_rejected")
def silver_subscribers_rejected():

    return get_rejected_records(
        spark.read.table("silver_subscribers_validated")
    )



# ==================================================
# SILVER TABLES - USAGE
# ==================================================

@dp.materialized_view(name="silver_usage_validated")
def silver_usage_validated():

    df = spark.read.table("bronze_usage")

    # Clean text columns
    df = clean_text(
        df,
        ["usage_id", "subscriber_id", "usage_month"]
    )

    # Convert usage month safely
    df = to_date_safe(df, ["usage_month"])

    # Convert numeric columns safely
    df = to_number_safe(
        df,
        {
            "data_used_gb": "DOUBLE",
            "voice_minutes": "INT",
            "sms_count": "INT",
            "dropped_calls": "INT",
            "bill_amount": "DOUBLE"
        }
    )

    # Detect duplicate usage IDs
    df = add_duplicate_rule(df, "usage_id")

    # Validation rules
    rules = [
        (
            F.col("usage_id").isNotNull() &
            (F.col("usage_id") != ""),
            "MISSING_USAGE_ID"
        ),
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("usage_month").isNotNull(),
            "INVALID_USAGE_MONTH"
        ),
        (
            F.col("data_used_gb") >= 0,
            "INVALID_DATA_USED"
        ),
        (
            F.col("voice_minutes") >= 0,
            "INVALID_VOICE_MINUTES"
        ),
        (
            F.col("sms_count") >= 0,
            "INVALID_SMS_COUNT"
        ),
        (
            F.col("dropped_calls") >= 0,
            "INVALID_DROPPED_CALLS"
        ),
        (
            F.col("bill_amount") >= 0,
            "INVALID_BILL_AMOUNT"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_USAGE_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_usage")
def silver_usage():

    return get_valid_records(
        spark.read.table("silver_usage_validated")
    )


@dp.materialized_view(name="silver_usage_rejected")
def silver_usage_rejected():

    return get_rejected_records(
        spark.read.table("silver_usage_validated")
    )



# ==================================================
# SILVER TABLES - TICKETS
# ==================================================

@dp.materialized_view(name="silver_tickets_validated")
def silver_tickets_validated():

    df = spark.read.table("bronze_tickets")

    # Clean text columns
    df = clean_text(
        df,
        [
            "ticket_id",
            "subscriber_id",
            "category",
            "priority",
            "ticket_status"
        ]
    )

    # Standardize text
    for c in ["category", "priority", "ticket_status"]:
        df = df.withColumn(c, F.upper(F.col(c)))

    # Convert date safely
    df = to_date_safe(df, ["created_date"])

    # Convert resolution hours safely
    df = to_number_safe(
        df,
        {"resolution_hours": "DOUBLE"}
    )

    # Detect duplicate ticket IDs
    df = add_duplicate_rule(df, "ticket_id")

    # Validation rules
    rules = [
        (
            F.col("ticket_id").isNotNull() &
            (F.col("ticket_id") != ""),
            "MISSING_TICKET_ID"
        ),
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("created_date").isNotNull() &
            (F.col("created_date") <= F.current_date()),
            "INVALID_CREATED_DATE"
        ),
        (
            F.col("category").isin(
                "BILLING", "NETWORK", "DEVICE",
                "PLAN_CHANGE", "OTHER"
            ),
            "INVALID_CATEGORY"
        ),
        (
            F.col("priority").isin("LOW", "MEDIUM", "HIGH"),
            "INVALID_PRIORITY"
        ),
        (
            F.col("ticket_status").isin(
                "OPEN", "RESOLVED", "ESCALATED"
            ),
            "INVALID_TICKET_STATUS"
        ),
        (
            (
                (F.col("ticket_status") == "RESOLVED") &
                F.col("resolution_hours").isNotNull() &
                (F.col("resolution_hours") >= 0)
            ) |
            (
                F.col("ticket_status").isin("OPEN", "ESCALATED") &
                F.col("resolution_hours").isNull()
            ),
            "TICKET_STATUS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_TICKET_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_tickets")
def silver_tickets():

    return get_valid_records(
        spark.read.table("silver_tickets_validated")
    )


@dp.materialized_view(name="silver_tickets_rejected")
def silver_tickets_rejected():

    return get_rejected_records(
        spark.read.table("silver_tickets_validated")
    )


@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():

    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    joined = subscribers.join(
        plans,
        on="plan_id",
        how="left"
    )

    return (
        joined
        .groupBy(
            "region",
            "plan_type",
            "plan_name"
        )
        .agg(
            F.countDistinct("subscriber_id").alias("total_subscribers"),

            F.countDistinct(
                F.when(
                    F.col("subscriber_status") == "ACTIVE",
                    F.col("subscriber_id")
                )
            ).alias("active_subscribers"),

            F.countDistinct(
                F.when(
                    F.col("subscriber_status") == "CHURNED",
                    F.col("subscriber_id")
                )
            ).alias("churned_subscribers"),

            F.countDistinct(
                F.when(
                    F.col("churn_reason") == "PRICE",
                    F.col("subscriber_id")
                )
            ).alias("price_churn"),

            F.countDistinct(
                F.when(
                    F.col("churn_reason") == "NETWORK",
                    F.col("subscriber_id")
                )
            ).alias("network_churn"),

            F.countDistinct(
                F.when(
                    F.col("churn_reason") == "COMPETITOR",
                    F.col("subscriber_id")
                )
            ).alias("competitor_churn"),

            F.countDistinct(
                F.when(
                    F.col("churn_reason") == "SERVICE",
                    F.col("subscriber_id")
                )
            ).alias("service_churn"),

            F.countDistinct(
                F.when(
                    F.col("churn_reason") == "RELOCATION",
                    F.col("subscriber_id")
                )
            ).alias("relocation_churn")
        )
        .withColumn(
            "churn_rate_percentage",
            F.round(
                F.col("churned_subscribers") /
                F.col("total_subscribers") * 100,
                2
            )
        )
    )

@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():

    usage = spark.read.table("silver_usage")
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    usage_with_subscribers = usage.join(
        subscribers,
        on="subscriber_id",
        how="left"
    )

    joined = usage_with_subscribers.join(
        plans,
        on="plan_id",
        how="left"
    )

    return (
        joined
        .withColumn(
            "usage_month",
            F.date_trunc("month", F.col("usage_month"))
        )
        .groupBy(
            "usage_month",
            "region",
            "plan_type"
        )
        .agg(
            F.countDistinct("subscriber_id").alias("subscriber_months"),

            F.round(F.sum("data_used_gb"), 2).alias("total_data_used_gb"),

            F.round(F.sum("voice_minutes"), 2).alias("total_voice_minutes"),

            F.sum("sms_count").alias("total_sms_count"),

            F.sum("dropped_calls").alias("total_dropped_calls"),

            F.round(F.sum("bill_amount"), 2).alias("total_revenue"),

            F.round(F.avg("bill_amount"), 2).alias("arpu"),

            F.round(F.avg("data_used_gb"), 2).alias("average_data_used_gb")
        )
    )

@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():

    tickets = spark.read.table("silver_tickets")
    subscribers = spark.read.table("silver_subscribers")

    joined = tickets.join(
        subscribers,
        on="subscriber_id",
        how="left"
    )

    return (
        joined
        .withColumn(
            "created_month",
            F.date_trunc("month", F.col("created_date"))
        )
        .groupBy(
            "created_month",
            "region",
            "category"
        )
        .agg(
            F.countDistinct("ticket_id").alias("total_tickets"),

            F.sum(
                F.when(F.col("ticket_status") == "OPEN", 1).otherwise(0)
            ).alias("open_tickets"),

            F.sum(
                F.when(F.col("ticket_status") == "RESOLVED", 1).otherwise(0)
            ).alias("resolved_tickets"),

            F.sum(
                F.when(F.col("ticket_status") == "ESCALATED", 1).otherwise(0)
            ).alias("escalated_tickets"),

            F.sum(
                F.when(F.col("priority") == "HIGH", 1).otherwise(0)
            ).alias("high_priority_tickets"),

            F.round(
                F.avg(
                    F.when(
                        F.col("ticket_status") == "RESOLVED",
                        F.col("resolution_hours")
                    )
                ),
                2
            ).alias("average_resolution_hours")
        )
    )


@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():

    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")
    usage = spark.read.table("silver_usage")
    tickets = spark.read.table("silver_tickets")

    # Calculate usage metrics for each subscriber
    usage_summary = (
        usage
        .groupBy("subscriber_id")
        .agg(
            F.sum("dropped_calls").alias("total_dropped_calls"),
            F.sum("data_used_gb").alias("total_data_used_gb"),
            F.avg("bill_amount").alias("average_bill_amount")
        )
    )

    # Calculate ticket count for each subscriber
    ticket_summary = (
        tickets
        .groupBy("subscriber_id")
        .agg(
            F.countDistinct("ticket_id").alias("total_tickets")
        )
    )

    # Join subscriber, plan, usage and ticket details
    joined = (
        subscribers
        .join(plans, on="plan_id", how="left")
        .join(usage_summary, on="subscriber_id", how="left")
        .join(ticket_summary, on="subscriber_id", how="left")
    )

    # Replace missing values
    joined = (
        joined
        .fillna({
            "total_dropped_calls": 0,
            "total_data_used_gb": 0,
            "average_bill_amount": 0,
            "total_tickets": 0
        })
    )

    # Create ticket and network bands
    joined = (
        joined
        .withColumn(
            "ticket_band",
            F.when(F.col("total_tickets") == 0, "NO_TICKETS")
            .when(F.col("total_tickets") <= 2, "1_TO_2_TICKETS")
            .otherwise("3_OR_MORE_TICKETS")
        )
        .withColumn(
            "network_band",
            F.when(F.col("total_dropped_calls") == 0, "NO_USAGE")
            .when(F.col("total_dropped_calls") <= 2, "GOOD")
            .when(F.col("total_dropped_calls") <= 4, "FAIR")
            .otherwise("POOR")
        )
    )

    # Aggregate churn patterns
    return (
        joined
        .groupBy(
            "plan_type",
            "ticket_band",
            "network_band"
        )
        .agg(
            F.countDistinct("subscriber_id").alias("total_subscribers"),

            F.countDistinct(
                F.when(
                    F.col("subscriber_status") == "CHURNED",
                    F.col("subscriber_id")
                )
            ).alias("churned_subscribers"),

            F.round(
                F.countDistinct(
                    F.when(
                        F.col("subscriber_status") == "CHURNED",
                        F.col("subscriber_id")
                    )
                ) /
                F.countDistinct("subscriber_id") * 100,
                2
            ).alias("churn_rate_percentage")
        )
    )


