# Email from ECMWF about optimizing the MARS retrievals

Roberto Cuccu commented:
Dear Carlos,
We verified your case in order to advice possible optimization in the staging and retrieval of your data.
The performed analysis has been done by leveraging the MARS List command together with the keyword "output=cost" as described in the end of the page. The purpose was to try to merge some of your requests and check if the number of involved tapes was increasing or not. If it was not increasing then the tentative merge has been considered in order to reduce the number of times the same tape was accessed. 

We indeed observed an issue on your scripts since it seems that multiple stage requests were requesting data from the same tape, and the stage requests are run consecutively before running the retrieval requests.

Indeed the recommendation would be to retrieve the data after their staging, since it cannot be guaranteed the data will be kept in cache and it is possible that at the moment of the retrieval requests the data need to be fetched again from the tapes.

In this case LEVTYPE=ML/HL/PL seems to be always on the same tape including analysis and forecast (TYPEs FC + AN), due to this we'd propose the merging of the 6 staging request into one:
LEVTYPE=ML/PL/HL 
TYPE=FC/AN
For TYPE=SFC and SOL, you could just group TYPE=FC/AN into one stage request per TYPE as these are often on the same tape.

Eventually, this should result in 3 stage requests and corresponding retrieve requests. Also the MARS retrievals for a month could be grouped into one.

In attachment you could find the proposed requests. 
[stage1](mars_tests/stage1.sh)
[stage2](mars_tests/stage2.sh)
[stage3](mars_tests/stage3.sh)
[retrieve1](mars_tests/stage1.sh)
[retrieve2](mars_tests/stage2.sh)
[retrieve3](mars_tests/stage3.sh)


As you can see, the requests would involve more data than what it is actually your need but you could benefit from the fact they are limiting the number of accesses to the same tape. A further optimization can be to reduce the number of steps (now set to ALL) if it is common to the merged requests. 
Please consider that we performed the analysis just using the listing and checking the returned request costs, but we did not assessed the actual staging times. 
Please let us know if you manage to try and let us know your feedback.
Best Regards
Roberto


## Comments
Stage1  the longest, since it includes level types ML/PL/HL


