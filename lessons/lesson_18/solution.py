def spec():
    raise NotImplementedError

def run_pipeline(stage):
    raise NotImplementedError

def execute_local(spark, raw, stage):
    raise NotImplementedError

def lakeflow(spark):
    raise NotImplementedError
