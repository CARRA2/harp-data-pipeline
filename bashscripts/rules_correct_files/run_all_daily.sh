PERIOD=202308
DOM=no-ar-ce

cd daily_mean_an
./grb_head_chng_daily_mean_an.ksh $PERIOD $DOM
cd ..

cd daily_mean_fc/
./grb_head_chng_daily_mean_fc.ksh $PERIOD $DOM
cd ..

cd daily_sum_fc/
./grb_head_chng_daily_sum_fc.ksh $PERIOD $DOM
cd ..

cd daily_minmax_fc/
./grb_head_chng_daily_minmax_fc.ksh $PERIOD $DOM
cd ..
