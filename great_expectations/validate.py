import great_expectations as gx
import duckdb
import sys

def run_validation():
    # Use ephemeral context
    context = gx.get_context(mode="ephemeral")
    
    # Connect to duckdb and read data to validate
    # Note: dbt creates tables in 'dev.main' schema by default unless overridden
    conn = duckdb.connect('/opt/airflow/data/duckdb/warehouse.duckdb')
    
    try:
        df = conn.execute("SELECT * FROM main.daily_active_users").df()
    except Exception as e:
        print(f"Could not read from main.daily_active_users: {e}")
        sys.exit(1)
        
    # Add Pandas Data Source
    datasource = context.sources.add_pandas(name="duckdb_datasource")
    data_asset = datasource.add_dataframe_asset(name="dau_asset")
    
    # Create expectation suite
    suite = context.add_expectation_suite(expectation_suite_name="dau_suite")
    
    # Expectation 1: event_date is not null
    suite.add_expectation(
        gx.core.ExpectationConfiguration(
            expectation_type="expect_column_values_to_not_be_null",
            kwargs={"column": "event_date"}
        )
    )
    # Expectation 2: dau is >= 0
    suite.add_expectation(
        gx.core.ExpectationConfiguration(
            expectation_type="expect_column_values_to_be_between",
            kwargs={"column": "dau", "min_value": 0}
        )
    )
    context.save_expectation_suite(suite)
    
    batch_request = data_asset.build_batch_request(dataframe=df)
    
    checkpoint = context.add_or_update_checkpoint(
        name="dau_checkpoint",
        validations=[{"batch_request": batch_request, "expectation_suite_name": "dau_suite"}],
    )
    
    result = checkpoint.run()
    if not result["success"]:
        print("Great Expectations validation failed!")
        sys.exit(1)
    
    print("Great Expectations validation passed successfully.")

if __name__ == "__main__":
    run_validation()
