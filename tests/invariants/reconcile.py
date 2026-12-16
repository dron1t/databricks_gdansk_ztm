def assert_layer_reconciles(input_df, *outputs):
    assert input_df.count() == sum(df.count() for df in outputs)
