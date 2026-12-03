df = sql("""SELECT observation FROM dataset_oecd_dsd_bimts_df_bimts_hs2017_2d
WHERE ref_area = 'Italy' AND counterpart_area = 'France' AND time_period = 2022 AND trade_flow = 'Exports'
AND adjustment = 'Balanced value' AND product_hs = 'Total'""")
print(f"Italy's total merchandise exports to France in 2022 were {float(df['observation'][0]):,.1f} million US dollars (balanced value).")
