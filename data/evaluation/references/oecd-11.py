df = sql("""SELECT product_hs, observation FROM dataset_oecd_dsd_bimts_df_bimts_hs2017_2d
WHERE ref_area = 'Germany' AND counterpart_area = 'United States' AND time_period = 2022 AND trade_flow = 'Exports'
AND adjustment = 'Balanced value' AND product_hs <> 'Total' ORDER BY observation DESC LIMIT 4""")
print("Largest HS 2-digit product groups exported by Germany to the United States in 2022 (million US dollars, balanced value):")
for _, r in df.iterrows():
    print(f"{r['product_hs']}: {float(r['observation']):,.1f}")
