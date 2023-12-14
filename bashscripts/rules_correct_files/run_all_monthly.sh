PERIOD=202308
DOM=no-ar-ce

cd monthly_mean_an
./grb_head_chng_monthly_mean_an.ksh $PERIOD $DOM
cd ..

cd monthly_mean_fc/
./grb_head_chng_monthly_mean_fc.ksh $PERIOD $DOM
cd ..

cd monthly_daysum_fc/
./grb_head_chng_monthly_daysum_fc.ksh $PERIOD $DOM
cd ..

cd monthly_minmax_fc/
./grb_head_chng_monthly_minmax_fc.ksh $PERIOD $DOM
cd ..
