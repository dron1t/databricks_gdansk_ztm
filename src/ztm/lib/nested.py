"""Small static JSON feeds. Keep parents and versions at separate grains."""
AGENCIES = 'agency ARRAY<STRUCT<\n  agencyId:BIGINT, agencyName:STRING, agencyUrl:STRING, agencyTimezone:STRING,\n  agencyLang:STRING, agencyPhone:STRING, agencyFareUrl:STRING, agencyEmail:STRING,\n  topologyVersions:STRUCT<topologies:ARRAY<STRUCT<versionNumber:BIGINT,startDate:DATE,endDate:DATE>>>\n>>'

def flatten_agencies(spark, path):
    raise NotImplementedError

def read_bom_json(spark, path):
    raise NotImplementedError

def read_spans(spark, path):
    raise NotImplementedError
