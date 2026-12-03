df = sql("""SELECT observation FROM dataset_oecd_dsd_batis_df_batis
WHERE ref_area = 'Germany' AND counterpart_area = 'United States' AND time_period = 2023 AND trade_flow = 'Exports'
AND service = 'Services' AND adjustment = 'Balanced'""")
print(f"Germany's total services exports to the United States in 2023 were {float(df['observation'][0]):,.1f} million US dollars (balanced).")
