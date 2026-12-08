# Weather pipeline POC

Use the NOAA U.S. Climate Reference Network five-minute observations from Champaign 9 SW, Illinois. Keep the annual station file locally in `data/` and record its checksum for reproducible replays. [2006 station file](https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/2006/CRNS0101-05-2006-IL_Champaign_9_SW.txt) · [NOAA field definitions](https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/README.txt)

The mock station replays December 17–23, 2006 UTC through the gateway. Use the [project specification](../docs/spec.md) for the event schema, replay controls, service layout, storage budget and acceptance drills.
