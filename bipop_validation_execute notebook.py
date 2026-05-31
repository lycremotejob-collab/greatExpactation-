# Databricks notebook source
# MAGIC %restart_python 

# COMMAND ----------

# MAGIC %pip install great_expectations

# COMMAND ----------

from ge_package import ge_package
import os
import shutil
from datetime import date
from pyspark.sql import SparkSession
from SparkManager import SparkManager
#define the data_source/database
#data_source='BIpop'
#database='prepared'
validation_list=[{
    "table":"address",
    "columnname":"country",
    "batchquery":"select * from  hive_metastore.prepared.address A",# 简单的规则直传表名的方法
    "faildquery":"select 1+2", 
    "ruletype":"expect_column_values_to_not_be_null",
    "ruleno":"R00101",
    "description":"prepared.unitmaintenanceschedulefact(technicianid) missing contactid exist in  prepared.contact"
    }, 
    {
    "table":"address",
    "columnname":"addressid",
    "batchquery":"select * from  hive_metastore.prepared.address A",
    "faildquery":"select 1+2", 
    "ruletype":"expect_column_values_to_not_be_null",
    "ruleno":"R00102",
    "description":"prepared.route(techniciancontactid) missing contactid exist in prepared.contact"
    }, 
    {
    "table":"unit",
    "columnname":"unitid",
    "batchquery":"select * from  hive_metastore.prepared.unit A",
    "faildquery":"select 1+2", 
    "ruletype":"expect_column_values_to_not_be_null",
    "ruleno":"R00103",
    "description":"prepared.shutdownfact(inservicebyuser8id) missing contactid exist in  prepared.contact"
    }, 
    {
    "table":"unit",
    "columnname":"unitid",
    "batchquery":"select * from  hive_metastore.prepared.unit A",
    "faildquery":"select 1+4", 
    "ruletype":"expect_column_values_to_be_unique",
    "ruleno":"R00104",
    "description":"unitid should be unique"
    }, 
    ]
gx_instance=ge_package(data_source='BIpop', database='prepared')

for validation_dict in validation_list: 
    results= gx_instance.value_check_validition(validation_dict)
    print(results)