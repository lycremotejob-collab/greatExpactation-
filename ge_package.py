from expectation_utils import expectation_utils
from SparkManager import SparkManager
from pyspark.sql import SparkSession
import great_expectations  as  gx 
import os
import shutil
import datetime
from datetime import date
from typing import List, Dict, Any, Optional
import json
import csv 
class ge_package:
    def __init__(self, data_source: str, database: str ):

        self.data_source = data_source
        self.database = database
        current_date = date.today().strftime("%Y%m%d")
        self.project_root_dir ="./Ge_Report/"+current_date+"/"+data_source+"/"+database
        self.log_file_path = self.project_root_dir+"/log/Ge_Report/gx_log.csv"    

    def _log_data(self, validation_result ):
        log_data = []
        run_timestamp = datetime.datetime.utcnow().isoformat()
        total_records = validation_result["results"][0].get("result", {}).get("element_count")
        failed_records = validation_result["results"][0].get("result", {}).get("unexpected_count")
        unexpected_percent =validation_result["results"][0].get("result", {}).get("unexpected_percent")  
        success_percent=1-unexpected_percent
        suite_name = validation_result["suite_name"]
        asset_name=validation_result.meta.get("active_batch_definition", {}).get("data_asset_name")
        cust_desc=validation_result["results"][0].get("expectation_config", {}).get("meta", {}).get("cust_desc")  
        rule_no=validation_result["results"][0].get("expectation_config", {}).get("meta", {}).get("rule_no")
        expectation_type=validation_result["results"][0].get("expectation_config", {}).get("type")
        failed_data_query =validation_result["results"][0].get("expectation_config", {}).get("meta", {}).get("failed_data_query")  
        if not validation_result.success: 
            if failed_data_query:
                try:
                    spark = SparkManager.get_spark_session()
                    #  LIMIT 50 records
                    limited_query = f"{failed_data_query} LIMIT 50"
                    failed_data_df = spark.sql(limited_query)
                    json_data = failed_data_df.selectExpr("to_json(struct(*)) as testjson").collect()
	    
                    truncated_json_data = [
                        json.dumps({k: v for k, v in json.loads(row.testjson).items() if k in list(json.loads(row.testjson).keys())[:50]})
                        for row in json_data
                    ]
                    
                    log_entry = {
                        "suite_name": suite_name,
                        "asset_name": asset_name,
                        "rule_no": rule_no,
                        "timestamp": run_timestamp,
                        "expectation_description": cust_desc,
                        "query": failed_data_query,
                        "rule_type": expectation_type,
                        "total_records_cnt":total_records,
                        "failed_record_count": failed_records,
                        "success_percent": success_percent,
                        "failed_record": json.dumps(truncated_json_data)
                    }
                    log_data.append(log_entry)
                except Exception as e:
                    self._log_error(suite_name, asset_name,rule_no, cust_desc, failed_data_query, e)
        else:
            log_entry = {
                "suite_name": suite_name,
                "asset_name": asset_name,
                "rule_no": rule_no,
                "timestamp": run_timestamp,
                "expectation_description": cust_desc,
                "query": failed_data_query,
                "rule_type": expectation_type,
                "total_records_cnt":total_records,
                "failed_record_count": failed_records,
                "success_percent": 1,
                "failed_record": json.dumps([])
            }
            log_data.append(log_entry)

        self._write_to_log_file(log_data)

    def _log_error(self, suite_name: str, asset_name: str,rule_no: str , expectation_description: str, query: str, error: Exception):
        
        error_message = f"Error executing query: {query}. Error: {error}"
        log_entry = {
            "suite_name": suite_name,
            "asset_name": asset_name,
            "rule_no": rule_no,
            "timestamp": datetime.datetime.utcnow().isoformat(),
            "expectation_description": expectation_description,
            "query": query,
            "rule_type": None,
            "total_records_cnt":total_records,
            "failed_record_count": failed_records,
            "success_percent": "NA",
            "failed_record": json.dumps([error_message])
        }
        self._write_to_log_file([log_entry])

    def _write_to_log_file(self, log_data: List[Dict[str, Any]]) -> None:
        """
        collect the log file
        """
        if not log_data:
            print("No data to log.")
            return

        try:
            # make dir
            os.makedirs(os.path.dirname(self.log_file_path), exist_ok=True)

            # use csv module write data
            with open(self.log_file_path, "a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(
                    file,
                    fieldnames=[
                        "suite_name", "asset_name", "rule_no","timestamp", "expectation_description",
                        "query", "rule_type", "total_records_cnt","failed_record_count", "success_percent", "failed_record"
                    ],
                    delimiter=",",
                    quotechar='"',
                    quoting=csv.QUOTE_NONNUMERIC  # Ensure all non-numeric values are enclosed in quotes 
                )
                if os.path.getsize(self.log_file_path) == 0:
                    # if the log file is null then write header
                    writer.writeheader()
                for log_entry in log_data:
                    writer.writerow(log_entry)

            print(f"Data logged to file {self.log_file_path}.")
        except Exception as e:
            print(f"Error writing to log file: {e}")

    def value_check_validition(self, validation_dict):
        from great_expectations.checkpoint import (
            SlackNotificationAction,
            UpdateDataDocsAction,)
        import great_expectations  as  gx 
        import os
        import shutil
        from datetime import date
        from pyspark.sql import SparkSession
        from typing import List, Dict, Any, Optional
        from SparkManager import SparkManager
        import csv 
        #spark = SparkSession.builder.appName("AppName").getOrCreate() 
        spark = SparkManager.get_spark_session() 
        context = gx.get_context(mode="file", project_root_dir=self.project_root_dir)
        log_file_path  = self.project_root_dir+"/log/dm_data_quality_gx_log.csv"
        table = validation_dict['table']
        columnname = validation_dict['columnname']
        batchquery = validation_dict['batchquery']
        faildquery = validation_dict['faildquery']
        method_name = validation_dict['ruletype']
        ruleno = validation_dict['ruleno']
        description=validation_dict['description']
        df_name = 'df_'+self.database+table
        data_source_name = self.data_source
        datasource_names = [data_sources["name"] for data_sources in context.list_datasources()]
        
        if data_source_name in  datasource_names:
            data_source = context.data_sources.get(data_source_name)
        else:
            data_source = context.data_sources.add_spark(name=data_source_name) 
        
        asset_name = self.database+'.'+table
        # check if the asset existed
        existing_assets = [asset.name for asset in data_source.assets]
        if asset_name in existing_assets:
            print(f"asset  {asset_name} already exist")
            data_asset = data_source.get_asset(asset_name)
        else:
            data_asset = data_source.add_dataframe_asset(name=asset_name)
            print(f"create new asset: {asset_name}")
        df=spark.sql(batchquery)
        batch_request = data_asset.build_batch_request(options={'dataframe': df})
        
        suite_name = asset_name+'_suite' 
        try: 
            suite = context.suites.get(name=suite_name)
            print(f"use existed suit: {suite_name}")
        except gx.exceptions.DataContextError:
            suite =gx.ExpectationSuite(name=suite_name)
            suite =context.suites.add(suite)
            print(f"create new suit: {suite_name}")
        
        #validator_name=asset_name+'_validator'
        validator = context.get_validator(
            batch_request=batch_request,
            expectation_suite=suite
            )
        getattr(expectation_utils, method_name)(validator,columnname,ruleno,faildquery,description)
        suit_json=suite_name+".json"    
        validator.save_expectation_suite(suit_json)
        # execute validation
        validation_result = validator.validate()
        context.build_data_docs()
        self._log_data( validation_result )

        # get the doc URL
        data_docs_url = context.get_docs_sites_urls()[0]["site_url"]
        print(f"Data Docs URL: {data_docs_url}")
        return
