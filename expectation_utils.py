class expectation_utils:
    @staticmethod
    def expect_column_values_to_not_be_null(validatorname,columnname,ruleno,failedquery,description) :
        expectation_config = validatorname.expect_column_values_to_not_be_null(column=columnname,
        meta= { 
                "rule_no":ruleno,
                "failed_data_query": failedquery,
                "cust_desc":description,
                "tags": ["custom", "important"],
                "created_by": "data_engineer",
        }
        )
        return 

    def expect_column_values_to_be_unique(validatorname,columnname,ruleno,failedquery,description) :
        expectation_config = validatorname.expect_column_values_to_be_unique(column=columnname,
        meta= { 
                "rule_no":ruleno,
                "failed_data_query": failedquery,
                "cust_desc":description,
                "tags": ["custom", "important"],
                "created_by": "data_engineer",
        }
        )
        return 