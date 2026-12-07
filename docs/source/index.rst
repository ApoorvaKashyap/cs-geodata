.. cs-geodata documentation master file, created by
   sphinx-quickstart on Wed Jul  1 17:39:37 2026.
   You can adapt this file completely to your liking, but it should at least
   contain the root `toctree` directive.

cs-geodata documentation
========================

A tool to clean and normalize CoRE Stack data into cloud-native GeoParquet and Parquet datasets. It classifies the data into core spatial entities, merges associated attribute layers around them, and separates static geometries from annual and sub-annual time series.

Currently tested on:
1. Microwatershed
2. Waterbodies
3. Tehsils

.. toctree::
   :maxdepth: 2
   :caption: Contents:

   getting_started
   usage
   settings
   descriptor
   architecture
   data_flow
   base_layer_checks
   data_checks
   api
