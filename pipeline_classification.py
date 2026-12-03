#!/usr/bin/env python3

import asyncio
import json
import os
from datetime import date

import httpx

# =========================================================
# CONFIG
# =========================================================

FINEDGE_TOKEN = os.environ["FINEDGE_TOKEN"]
WORKER_URL    = os.environ["WORKER_URL"].rstrip("/")
WORKER_TOKEN  = os.environ["WORKER_TOKEN"]

OUTPUT_FILE          = "classification.json"
FUNDAMENTAL_FILE     = "fundamental.json"
IPO_DATA_FILE        = "ipo_data.json"   # same tracker file the master pipeline reads

# bse.json is produced by pipeline_master.py's build_bse_master() with
# BSE_ONLY_EXCLUSIVE=True — it already contains ONLY stocks that have no
# nse_code (i.e. genuinely BSE-only, not dual-listed). Folding it in here
# means classification.json becomes the single combined output, so a
# separate bse_classification.json (which never pruned stale entries and
# caused the same company to show twice on the site) is no longer needed.
BSE_INPUT_FILE       = "bse.json"

CONCURRENCY = 4
BATCH_SIZE  = 25
RATE_DELAY  = 0.25
RETRY       = 3

MIN_MARKET_CAP_CR = 10

# ── Profile cache ──
# company-profile data (sector / sub_industry / description) almost never
# changes, so it is fetched ONCE per symbol and reused from R2 on later runs.
# Only these get (re)fetched from Finedge on a normal daily run:
#   • symbols not in the cache yet (new listings / new BSE-exclusive rows)
#   • symbols whose cached profile has no sector/industry/sub_industry yet
#     (fresh IPOs where Finedge hasn't populated the profile) — daily
#   • IPO-sourced symbols with no profile at all — daily
#   • non-IPO symbols with no profile at all — every MISSING_RETRY_DAYS
#   • entries older than PROFILE_MAX_AGE_DAYS (periodic refresh; 0 = never)
# FORCE_REFRESH=1 env → refetch every profile this run.
PROFILE_CACHE_FILE   = "profile_cache.json"
FORCE_REFRESH        = os.environ.get("FORCE_REFRESH", "").strip() in ("1", "true", "yes")
PROFILE_MAX_AGE_DAYS = int(os.environ.get("PROFILE_MAX_AGE_DAYS", "30"))
MISSING_RETRY_DAYS   = 3

# Only these profile fields are cached (market_cap intentionally dropped —
# it is stale in company-profile; live mcap now comes from the quote API).
PROFILE_CACHE_FIELDS = (
    "name", "description", "website", "bse_code", "nse_code",
    "macro_sector", "sector", "industry", "sub_industry",
)

# ── Live market cap (quote API) ──
# ONE call with no symbol param returns the full universe, keyed by symbol:
# {"ITC": {"market_cap": 335789.75, ...}, ...} — market_cap already in ₹ Crore.

# =========================================================
# SECTOR GROUP MAP
# sub_industry → sector_group
# =========================================================

SECTOR_GROUP_MAP = {

    # ── Energy ──
    "Refineries & Marketing":                   "Energy",
    "Oil Exploration & Production":             "Energy",
    "Gas Transmission/Marketing":               "Energy",
    "LPG/CNG/PNG/LNG Supplier":                 "Energy",
    "Coal":                                     "Energy",
    "Lubricants":                               "Energy",
    "Oil Equipment & Services":                 "Energy",
    "Oil Storage & Transportation":             "Energy",
    "Trading - Gas":                            "Energy",
    "Offshore Support Solution Drilling":       "Energy",
    "Trading Coal":                             "Energy",

    # ── Metals & Mining ──
    "Iron & Steel":                             "Metals & Mining",
    "Iron & Steel Products":                    "Metals & Mining",
    "Aluminium":                                "Metals & Mining",
    "Zinc":                                     "Metals & Mining",
    "Copper":                                   "Metals & Mining",
    "Industrial Minerals":                      "Metals & Mining",
    "Diversified Metals":                       "Metals & Mining",
    "Precious Metals":                          "Metals & Mining",
    "Ferro & Silica Manganese":                 "Metals & Mining",
    "Trading - Metals":                         "Metals & Mining",
    "Sponge Iron":                              "Metals & Mining",
    "Pig Iron":                                 "Metals & Mining",
    "Trading - Minerals":                       "Metals & Mining",
    "Aluminium, Copper & Zinc Products":        "Metals & Mining",
    "Aluminium Copper & Zinc Products":         "Metals & Mining",

    # ── Banks ──
    "Private Sector Bank":                      "Banks",
    "Public Sector Bank":                       "Banks",
    "Other Bank":                                "Banks",

    # ── Financial Services ──
    "Non Banking Financial Company (NBFC)":     "Financial Services",
    "Housing Finance Company":                  "Financial Services",
    "Financial Institution":                    "Financial Services",
    "Investment Company":                       "Financial Services",
    "Holding Company":                          "Financial Services",
    "Other Financial Services":                 "Financial Services",
    "Microfinance Institutions":                "Financial Services",
    "Life Insurance":                           "Financial Services",
    "General Insurance":                        "Financial Services",
    "Insurance Distributors":                   "Financial Services",
    "Stockbroking & Allied":                    "Financial Services",
    "Asset Management Company":                 "Financial Services",
    "Exchange and Data Platform":               "Financial Services",
    "Financial Products Distributor":           "Financial Services",
    "Depositories, Clearing Houses and Other Intermediaries": "Financial Services",
    "Depositories Clearing Houses and Other Intermediaries":  "Financial Services",
    "Other Capital Market related Services":    "Financial Services",
    "Ratings":                                  "Financial Services",
    "Financial Technology (Fintech)":           "Financial Services",

    # ── Automobiles ──
    "Passenger Cars & Utility Vehicles":        "Automobiles",
    "Commercial Vehicles":                      "Automobiles",
    "2/3 Wheelers":                             "Automobiles",
    "Auto Components & Equipments":             "Automobiles",
    "Tyres & Rubber Products":                  "Automobiles",
    "Tractors":                                 "Automobiles",
    "Auto -Dealer":                              "Automobiles",
    "Auto Dealer":                               "Automobiles",
    "Auto Dealers":                              "Automobiles",
    "Trading - Auto Components":                "Automobiles",
    "Construction Vehicles":                    "Automobiles",
    "Dealers-Commercial Vehicles, Tractors, Construction Vehicles": "Automobiles",

    # ── Chemicals ──
    "Specialty Chemicals":                      "Chemicals",
    "Commodity Chemicals":                      "Chemicals",
    "Dyes And Pigments":                        "Chemicals",
    "Petrochemicals":                           "Chemicals",
    "Industrial Gases":                         "Chemicals",
    "Carbon Black":                             "Chemicals",
    "Printing Inks":                            "Chemicals",
    "Trading - Chemicals":                      "Chemicals",
    "Explosives":                               "Chemicals",

    # ── Cement ──
    "Cement & Cement Products":                 "Cement",

    # ── Pharma ──
    "Pharmaceuticals":                          "Pharma",

    # ── Healthcare ──
    "Hospital":                                 "Healthcare",
    "Healthcare Service Provider":              "Healthcare",
    "Healthcare Research, Analytics & Technology": "Healthcare",
    "Medical Equipment & Supplies":             "Healthcare",
    "Biotechnology":                            "Healthcare",

    # ── Defence ──
    "Aerospace & Defense":                      "Defence",
    "Ship Building & Allied Services":          "Defence",

    # ── Wires & Cables ──
    "Cables - Electricals":                     "Wires & Cables",

    # ── Environmental Services ──
    "Water Treatment":                          "Environmental Services",
    "Waste Management":                         "Environmental Services",
    "Water Supply & Management":                "Environmental Services",

    # ── IT Services ──
    "Computers - Software & Consulting":        "Information Technology",
    "IT Enabled Services":                      "Information Technology",

    # ── Software ──
    "Software Products":                        "Information Technology",

    # ── IT Hardware ──
    "Computers Hardware & Equipments":          "Information Technology",

    # ── Power ──
    "Power Generation":                         "Power",
    "Power - Transmission":                     "Power",
    "Power Distribution":                       "Power",
    "Integrated Power Utilities":               "Power",
    "Power Trading":                            "Power",
    "Multi Utilities":                          "Power",
    "Other Utilities":                          "Power",

    # ── Telecom ──
    "Telecom - Cellular & Fixed line services": "Telecom",
    "Telecom - Infrastructure":                 "Telecom",
    "Telecom - Equipment & Accessories":        "Telecom",
    "Telecom -  Equipment & Accessories":       "Telecom",
    "Other Telecom Services":                   "Telecom",

    # ── FMCG ──
    "Diversified FMCG":                         "FMCG",
    "Packaged Foods":                           "FMCG",
    "Personal Care":                            "FMCG",
    "Other Beverages":                          "FMCG",
    "Tea & Coffee":                              "FMCG",
    "Edible Oil":                               "FMCG",
    "Dairy Products":                           "FMCG",
    "Breweries & Distilleries":                 "FMCG",
    "Other Food Products":                      "FMCG",
    "Household Products":                       "FMCG",
    "Cigarettes & Tobacco Products":            "FMCG",

    # ── Infrastructure ──
    "Civil Construction":                       "Infrastructure",
    "Other Construction Materials":             "Infrastructure",
    "Road Assets–Toll, Annuity, Hybrid-Annuity": "Infrastructure",

    # ── Real Estate ──
    "Residential, Commercial Projects":         "Real Estate",
    "Residential Commercial Projects":          "Real Estate",
    "Real Estate related services":             "Real Estate",

    # ── Retail ──
    "Speciality Retail":                        "Retail",
    "Diversified Retail":                       "Retail",
    "E-Retail/ E-Commerce":                     "Retail",
    "Internet & Catalogue Retail":              "Retail",
    "Pharmacy Retail":                          "Retail",
    "Distributors":                             "Retail",

    # ── Electrical Equipment ──
    "Heavy Electrical Equipment":               "Electrical Equipment",
    "Other Electrical Equipment":               "Electrical Equipment",

    # ── Agriculture ──
    "Fertilizers":                              "Agriculture",
    "Pesticides & Agrochemicals":               "Agriculture",
    "Animal Feed":                              "Agriculture",
    "Sugar":                                     "Agriculture",
    "Other Agricultural Products":              "Agriculture",
    "Meat Products including Poultry":          "Agriculture",
    "Seafood":                                   "Agriculture",

    # ── Logistics ──
    "Logistics Solution Provider":              "Logistics",
    "Shipping":                                  "Logistics",
    "Port & Port services":                     "Logistics",
    "Airport & Airport services":               "Logistics",
    "Road Transport":                           "Logistics",
    "Transport Related Services":               "Logistics",
    "Dredging":                                  "Logistics",

    # ── Travel & Hospitality ──
    "Hotels & Resorts":                         "Travel & Hospitality",
    "Airline":                                   "Travel & Hospitality",
    "Restaurants":                               "Travel & Hospitality",
    "Tour, Travel Related Services":            "Travel & Hospitality",
    "Amusement Parks/ Other Recreation":        "Travel & Hospitality",
    "Tour Travel Related Services":             "Travel & Hospitality",
    "Wellness":                                  "Travel & Hospitality",

    # ── Industrials ──
    "Industrial Products":                      "Industrials",
    "Other Industrial Products":                "Industrials",
    "Compressors, Pumps & Diesel Engines":      "Industrials",
    "Compressors Pumps & Diesel Engines":       "Industrials",
    "Castings & Forgings":                      "Industrials",
    "Abrasives & Bearings":                     "Industrials",
    "Plastic Products - Industrial":            "Industrials",
    "Packaging":                                 "Industrials",
    "Glass - Industrial":                       "Industrials",
    "Electrodes & Refractories":                "Industrials",
    "Railway Wagons":                           "Industrials",
    "Rubber":                                    "Industrials",

    # ── Consumer Durables ──
    "Household Appliances":                     "Consumer Durables",
    "Consumer Electronics":                     "Consumer Durables",
    "Granites & Marbles":                       "Consumer Durables",
    "Leisure Products":                         "Consumer Durables",
    "Cycles":                                    "Consumer Durables",
    "Diversified consumer products":            "Consumer Durables",
    "Footwear":                                  "Consumer Durables",
    "Furniture, Home Furnishing":               "Consumer Durables",
    "Furniture Home Furnishing":                "Consumer Durables",
    "Houseware":                                 "Consumer Durables",
    "Sanitary Ware":                             "Consumer Durables",
    "Plywood Boards/ Laminates":                 "Consumer Durables",
    "Glass - Consumer":                          "Consumer Durables",
    "Leather And Leather Products":              "Consumer Durables",
    "Plastic Products - Consumer":               "Consumer Durables",
    "Ceramics":                                  "Consumer Durables",
    "Gems, Jewellery And Watches":               "Consumer Durables",
    "Gems Jewellery And Watches":                "Consumer Durables",
    "Paints":                                    "Consumer Durables",
    "Stationary":                                "Consumer Durables",

    # ── Entertainment ──
    "Media & Entertainment":                    "Entertainment",
    "TV Broadcasting & Software Production":    "Entertainment",
    "Film Production, Distribution & Exhibition": "Entertainment",
    "Film Production Distribution & Exhibition":  "Entertainment",
    "Digital Entertainment":                    "Entertainment",
    "Advertising & Media Agencies":              "Entertainment",
    "Web based media and service":               "Entertainment",
    "Print Media":                               "Entertainment",
    "Printing & Publication":                    "Entertainment",
    "Electronic Media":                          "Entertainment",

    # ── Business Services ──
    "Diversified Commercial Services":           "Business Services",
    "Trading & Distributors":                    "Business Services",
    "Consulting Services":                       "Business Services",
    "Business Process Outsourcing (BPO)/ Knowledge Process Outsourcing (KPO)": "Business Services",
    "Other Consumer Services":                   "Business Services",
    "Data Processing Services":                  "Business Services",

    # ── Education ──
    "Education":                                 "Education",
    "E-Learning":                                "Education",

    # ── Paper & Packaging ──
    "Paper & Paper Products":                    "Paper & Packaging",
    "Forest Products":                           "Paper & Packaging",
    "Jute & Jute Products":                      "Paper & Packaging",

    # ── Textiles ──
    "Other Textile Products":                    "Textiles",
    "Garments & Apparels":                       "Textiles",
    "Trading - Textile Products":                "Textiles",

    # ── Diversified ──
    "Diversified":                               "Diversified",
}

# =========================================================
# INDUSTRY MAP
# sub_industry → display_industry
# =========================================================

INDUSTRY_MAP = {
    "Other Agricultural Products": "Agri Products",
    "Sugar": "Sugar",
    "Pesticides & Agrochemicals": "Agrochemicals",
    "Fertilizers": "Fertilizers",
    "Animal Feed": "Agri Products",
    "Seafood": "Agri Products",
    "Meat Products including Poultry": "Agri Products",
    "Auto Components & Equipments": "Auto Components",
    "Tyres & Rubber Products": "Tyres & Rubber",
    "2/3 Wheelers": "2/3 Wheelers",
    "Passenger Cars & Utility Vehicles": "Passenger Vehicles",
    "Construction Vehicles": "Commercial Vehicles",
    "Commercial Vehicles": "Commercial Vehicles",
    "Tractors": "Commercial Vehicles",
    "Auto -Dealer": "Auto Dealers",
    # NOTE: Finedge sometimes returns "Auto Dealer" (no hyphen, singular) as
    # the raw sub_industry instead of "Auto -Dealer" (seen on BIKEWO). Both
    # variants are mapped here so they land in the same display_industry
    # bucket instead of BIKEWO falling through to its own raw-string group.
    "Auto Dealer": "Auto Dealers",
    "Auto Dealers": "Auto Dealers",
    "Trading - Auto Components": "Auto Components",
    "Dealers-Commercial Vehicles, Tractors, Construction Vehicles": "Commercial Vehicles",
    "Private Sector Bank": "Private Banks",
    "Public Sector Bank": "PSU Banks",
    "Other Bank": "Other Banks",
    "Stockbroking & Allied": "Stockbroking",
    "Asset Management Company": "Asset Management",
    # Capital-markets infrastructure sub_industries (exchanges, depositories,
    # ratings agencies, other cap-market services) are consolidated into one
    # "Capital Mkt Infra" bucket — each was previously its own 1-3 stock
    # display_industry group (Exchanges, Depositories, Ratings, Other Cap
    # Markets), which is too thin a sample to rank meaningfully on its own.
    "Exchange and Data Platform": "Capital Mkt Infra",
    "Financial Products Distributor": "Wealth Mgmt",
    "Depositories, Clearing Houses and Other Intermediaries": "Capital Mkt Infra",
    "Depositories Clearing Houses and Other Intermediaries": "Capital Mkt Infra",
    "Other Capital Market related Services": "Capital Mkt Infra",
    "Ratings": "Capital Mkt Infra",
    "Financial Technology (Fintech)": "Fintech",
    "Non Banking Financial Company (NBFC)": "NBFC",
    "Other Financial Services": "Other Financials",
    "Investment Company": "Investment Cos",
    "Holding Company": "Holding Cos",
    "Housing Finance Company": "Housing Finance",
    "Financial Institution": "Fin Institutions",
    "Microfinance Institutions": "Microfinance",
    "Life Insurance": "Life Insurance",
    "General Insurance": "General Insurance",
    "Insurance Distributors": "Insurance Broking",
    "Diversified Commercial Services": "Commercial Services",
    "Trading & Distributors": "Trading & Distribution",
    # Consulting folded into the "Other Services" bucket (alongside Other
    # Consumer Services / Data Processing Services below) rather than
    # standing alone as a single-stock group.
    "Consulting Services": "Other Services",
    "Business Process Outsourcing (BPO)/ Knowledge Process Outsourcing (KPO)": "BPO/KPO",
    "Other Consumer Services": "Other Services",
    "Data Processing Services": "Other Services",
    "Cement & Cement Products": "Cement",
    "Specialty Chemicals": "Specialty Chemicals",
    "Commodity Chemicals": "Commodity Chemicals",
    "Dyes And Pigments": "Dyes & Pigments",
    "Petrochemicals": "Petrochemicals",
    "Trading - Chemicals": "Specialty Chemicals",
    "Explosives": "Specialty Chemicals",
    "Industrial Gases": "Industrial Gases",
    "Carbon Black": "Specialty Chemicals",
    "Printing Inks": "Specialty Chemicals",
    "Household Appliances": "Appliances",
    "Consumer Electronics": "Electronics",
    "Plywood Boards/ Laminates": "Building Materials",
    "Footwear": "Footwear",
    "Ceramics": "Building Materials",
    "Plastic Products - Consumer": "Plastic Products",
    "Furniture Home Furnishing": "Furniture",
    "Furniture, Home Furnishing": "Furniture",
    "Granites & Marbles": "Building Materials",
    "Leather And Leather Products": "Leather",
    "Houseware": "Appliances",
    "Leisure Products": "Other Durables",
    "Sanitary Ware": "Building Materials",
    "Diversified consumer products": "Other Durables",
    "Glass - Consumer": "Other Durables",
    "Cycles": "Other Durables",
    "Paints": "Paints",
    "Stationary": "Stationery",
    "Gems, Jewellery And Watches": "Jewellery",
    "Gems Jewellery And Watches": "Jewellery",
    "Aerospace & Defense": "Aerospace & Defense",
    "Ship Building & Allied Services": "Shipbuilding",
    "Education": "Education",
    "E-Learning": "E-Learning",
    "Heavy Electrical Equipment": "Heavy Electricals",
    "Other Electrical Equipment": "Electrical Equipment",
    "Refineries & Marketing": "Refineries",
    "Lubricants": "Lubricants",
    "LPG/CNG/PNG/LNG Supplier": "Gas Distribution",
    "Oil Exploration & Production": "Oil E&P",
    "Oil Equipment & Services": "Oil Services",
    "Offshore Support Solution Drilling": "Oil Services",
    "Coal": "Coal",
    "Oil Storage & Transportation": "Oil Services",
    "Gas Transmission/Marketing": "Gas Distribution",
    "Trading - Gas": "Gas Distribution",
    "Trading Coal": "Coal",
    "Media & Entertainment": "Media & Entertainment",
    "Film Production, Distribution & Exhibition": "Film & OTT",
    "Film Production Distribution & Exhibition": "Film & OTT",
    "TV Broadcasting & Software Production": "Broadcasting",
    # Advertising folded into Print Media (both small, Entertainment-adjacent
    # media businesses) instead of standing alone as a single-stock group.
    "Advertising & Media Agencies": "Print Media",
    "Print Media": "Print Media",
    "Printing & Publication": "Print Media",
    "Web based media and service": "Digital Media",
    "Digital Entertainment": "Film & OTT",
    "Electronic Media": "Broadcasting",
    "Waste Management": "Waste Management",
    "Water Supply & Management": "Water Management",
    "Water Treatment": "Water Treatment",
    "Other Food Products": "Food Products",
    "Packaged Foods": "Packaged Foods",
    "Breweries & Distilleries": "Beverages",
    "Edible Oil": "Edible Oil",
    "Tea & Coffee": "Tea & Coffee",
    "Personal Care": "Personal Care",
    "Dairy Products": "Dairy",
    "Household Products": "Household Products",
    "Diversified FMCG": "Diversified FMCG",
    "Other Beverages": "Beverages",
    "Cigarettes & Tobacco Products": "Tobacco",
    "Medical Equipment & Supplies": "Med Devices",
    "Healthcare Service Provider": "Healthcare Services",
    "Healthcare Research, Analytics & Technology": "Health Tech",
    "Biotechnology": "Biotech",
    "Hospital": "Hospitals",
    "Computers Hardware & Equipments": "IT Hardware",
    "Computers - Software & Consulting": "IT Services",
    "IT Enabled Services": "IT Services",
    "Software Products": "Software Products",
    "Industrial Products": "Industrial Products",
    "Packaging": "Packaging",
    "Plastic Products - Industrial": "Plastic Products",
    "Other Industrial Products": "Industrial Products",
    "Castings & Forgings": "Castings & Forgings",
    "Electrodes & Refractories": "Electrodes & Refractories",
    "Rubber": "Rubber",
    "Compressors, Pumps & Diesel Engines": "Machinery",
    "Compressors Pumps & Diesel Engines": "Machinery",
    "Abrasives & Bearings": "Machinery",
    "Aluminium Copper & Zinc Products": "Non-Ferrous Metals",
    "Glass - Industrial": "Other Industrials",
    "Railway Wagons": "Railways",
    "Civil Construction": "Civil Construction",
    "Other Construction Materials": "Construction Materials",
    "Road Assets–Toll, Annuity, Hybrid-Annuity": "Road Assets",
    "Logistics Solution Provider": "3PL Logistics",
    "Shipping": "Shipping",
    "Port & Port services": "Ports",
    "Road Transport": "Road Transport",
    "Airport & Airport services": "Airports",
    "Transport Related Services": "Transport Services",
    "Dredging": "Shipping",
    "Iron & Steel Products": "Steel",
    "Iron & Steel": "Steel",
    "Industrial Minerals": "Minerals & Mining",
    "Aluminium, Copper & Zinc Products": "Non-Ferrous Metals",
    "Aluminium": "Aluminium",
    "Ferro & Silica Manganese": "Steel",
    "Trading - Metals": "Metals Trading",
    "Sponge Iron": "Steel",
    "Diversified Metals": "Non-Ferrous Metals",
    "Copper": "Non-Ferrous Metals",
    "Trading - Minerals": "Minerals & Mining",
    "Zinc": "Non-Ferrous Metals",
    "Pig Iron": "Steel",
    "Precious Metals": "Non-Ferrous Metals",
    "Paper & Paper Products": "Paper",
    "Jute & Jute Products": "Paper",
    "Forest Products": "Paper",
    "Pharmaceuticals": "Pharmaceuticals",
    "Power Generation": "Power Generation",
    "Integrated Power Utilities": "Integrated Power",
    # Power Distribution and Power Transmission merged into one "Power T&D"
    # bucket — each was a single-stock display_industry group on its own
    # (ADANIENSOL / POWERGRID respectively).
    "Power Distribution": "Power T&D",
    "Power - Transmission": "Power T&D",
    "Power Trading": "Power Generation",
    "Multi Utilities": "Utilities",
    "Other Utilities": "Utilities",
    "Residential, Commercial Projects": "Real Estate",
    "Residential Commercial Projects": "Real Estate",
    "Real Estate related services": "Real Estate Services",
    "Speciality Retail": "Specialty Retail",
    "Diversified Retail": "Diversified Retail",
    "E-Retail/ E-Commerce": "E-Commerce",
    "Internet & Catalogue Retail": "E-Commerce",
    "Distributors": "Distribution",
    "Pharmacy Retail": "Pharmacy Retail",
    "Telecom -  Equipment & Accessories": "Telecom Equipment",
    "Telecom - Equipment & Accessories": "Telecom Equipment",
    "Telecom - Infrastructure": "Telecom Infra",
    "Telecom - Cellular & Fixed line services": "Telecom Services",
    "Other Telecom Services": "Telecom Services",
    "Other Textile Products": "Textiles",
    "Garments & Apparels": "Garments",
    "Trading - Textile Products": "Textiles",
    "Hotels & Resorts": "Hotels",
    "Restaurants": "Restaurants",
    "Tour, Travel Related Services": "Travel Services",
    "Airline": "Airlines",
    "Amusement Parks/ Other Recreation": "Recreation",
    "Wellness": "Travel Services",
    "Tour Travel Related Services": "Travel Services",
    "Cables - Electricals": "Wires & Cables",
    "Diversified": "Diversified",
}

# =========================================================
# Sub-industries where description override is SKIPPED
# sector_group and display_industry will always come from
# the sub_industry map for these categories
# =========================================================

# =========================================================
# IPO TRACKER INDUSTRY MAP
# ipo_data.json's own "industry" field (a different, smaller taxonomy
# than Finedge's sub_industry) → (sector_group, display_industry).
# Used as a fallback when Finedge has no usable classification yet for a
# freshly-listed IPO stock — see IPO_INDUSTRY_FALLBACK usage below.
# =========================================================

IPO_TRACKER_INDUSTRY_MAP = {
    "Agriculture":                          ("Agriculture", "Agri Products"),
    "Aluminium & Aluminium Products":       ("Metals & Mining", "Aluminium"),
    "Automobile Two & Three Wheelers":      ("Automobiles", "2/3 Wheelers"),
    "Cable":                                ("Wires & Cables", "Wires & Cables"),
    "Chemicals":                            ("Chemicals", "Specialty Chemicals"),
    "Consumer Food":                        ("FMCG", "Packaged Foods"),
    "Diamond & Jewellery":                  ("Consumer Durables", "Jewellery"),
    "Educational Institutions":             ("Education", "Education"),
    "Electric Equipment":                   ("Electrical Equipment", "Electrical Equipment"),
    "Engineering":                          ("Industrials", "Industrial Products"),
    "Engineering - Construction":           ("Infrastructure", "Civil Construction"),
    "Film Production":                      ("Entertainment", "Film & OTT"),
    "Finance - Asset Management":           ("Financial Services", "Asset Management"),
    "Finance - Investment":                 ("Financial Services", "Investment Cos"),
    "Finance - NBFC":                       ("Financial Services", "NBFC"),
    "Finance - Others":                     ("Financial Services", "Other Financials"),
    "Glass":                                ("Consumer Durables", "Building Materials"),
    "Hospital & Healthcare Services":       ("Healthcare", "Hospitals"),
    "Hotel":                                ("Travel & Hospitality", "Hotels"),
    "IT - Software":                        ("Information Technology", "IT Services"),
    "Logistics":                            ("Logistics", "3PL Logistics"),
    "Metal - Ferrous":                      ("Metals & Mining", "Steel"),
    "Metal - Non Ferrous":                  ("Metals & Mining", "Non-Ferrous Metals"),
    "Mining & Minerals":                    ("Metals & Mining", "Minerals & Mining"),
    "Oil Exploration":                      ("Energy", "Oil E&P"),
    "Packaging":                            ("Industrials", "Packaging"),
    "Paper & Paper Products":               ("Paper & Packaging", "Paper"),
    "Petrochemicals":                       ("Chemicals", "Petrochemicals"),
    "Pharmaceuticals & Drugs":              ("Pharma", "Pharmaceuticals"),
    "Plastic Products":                     ("Industrials", "Plastic Products"),
    "Power Generation/Distribution":        ("Power", "Power Generation"),
    "Retailing":                            ("Retail", "Diversified Retail"),
    "Rubber Products":                      ("Industrials", "Rubber"),
    "Steel & Iron Products":                ("Metals & Mining", "Steel"),
    "Steel/Sponge Iron/Pig Iron":           ("Metals & Mining", "Steel"),
    "Telecommunication - Service Provider": ("Telecom", "Telecom Services"),
    "Textile":                              ("Textiles", "Textiles"),
    "Travel Services":                      ("Travel & Hospitality", "Travel Services"),
    "e-Commerce":                           ("Retail", "E-Commerce"),
}

# =========================================================
# Sub-industries whose sub_industry mapping is already a reliable,
# well-established primary-business signal from Finedge — description
# keyword overrides are skipped for these so an ancillary business line
# mentioned in the company description (e.g. a metals/mining company's
# captive solar/wind power plants) can't hijack the whole company's
# classification. Originally only banks were exempt; extended after
# HINDZINC (core business: zinc/lead/silver mining — sub_industry "Zinc")
# got reclassified as sector_group "Power" purely because its description
# mentions "Wind Energy" (a captive/ancillary segment), matching the
# renewable-energy keyword rule in DESCRIPTION_SECTOR_MAP below.
# =========================================================

DESCRIPTION_OVERRIDE_EXEMPT = {
    "Private Sector Bank",
    "Public Sector Bank",
    "Other Bank",
    "Iron & Steel",
    "Iron & Steel Products",
    "Aluminium",
    "Zinc",
    "Copper",
    "Industrial Minerals",
    "Diversified Metals",
    "Precious Metals",
    "Ferro & Silica Manganese",
    "Trading - Metals",
    "Sponge Iron",
    "Pig Iron",
    "Trading - Minerals",
    "Aluminium, Copper & Zinc Products",
    "Aluminium Copper & Zinc Products",
    # Capital-markets infrastructure: descriptions of exchanges, depositories
    # and rating agencies mention "mutual fund" (BSE StAR MF) or "depository
    # participant" (CDSL/NSDL), which used to pull them into Asset Management /
    # Stockbroking. The sub_industry is the reliable signal here.
    "Exchange and Data Platform",
    "Depositories, Clearing Houses and Other Intermediaries",
    "Depositories Clearing Houses and Other Intermediaries",
    "Ratings",
}

# =========================================================
# SYMBOL OVERRIDES — (sector_group, display_industry)
# Highest priority: beats both the description keywords and the
# sub_industry map. Only for well-known names whose business is clear but
# whose Finedge data/description sends them to the wrong bucket:
#   • RTAs (CAMS, KFINTECH): description is full of "mutual fund"
#     → was landing in Asset Management.
#   • IEX: sub_industry "Power Trading" → was landing in Power / Power
#     Generation, though it is a power *exchange* (Nifty Capital Markets member).
#   • AMCs: descriptions mention PMS / advisory, and the Wealth Mgmt
#     keyword rule runs before the Asset Management one.
# Keep this list short; fix the maps first when a whole group is wrong.
# =========================================================

_CMI = ("Financial Services", "Capital Mkt Infra")
_AMC = ("Financial Services", "Asset Management")
_WLT = ("Financial Services", "Wealth Mgmt")
_BRK = ("Financial Services", "Stockbroking")
_FTC = ("Financial Services", "Fintech")

SYMBOL_OVERRIDES: dict[str, tuple[str, str]] = {
    # exchanges, depositories, RTAs, ratings
    "BSE": _CMI, "MCX": _CMI, "IEX": _CMI,
    "CDSL": _CMI, "NSDL": _CMI,
    "CAMS": _CMI, "KFINTECH": _CMI,
    "ICRA": _CMI, "CARERATING": _CMI,
    # asset management companies
    "HDFCAMC": _AMC, "NAM-INDIA": _AMC, "ICICIAMC": _AMC,
    "ABSLAMC": _AMC, "UTIAMC": _AMC, "CRAMC": _AMC,
    # wealth managers
    "360ONE": _WLT, "NUVAMA": _WLT, "ANANDRATHI": _WLT,
    # brokers
    "ANGELONE": _BRK, "GROWW": _BRK, "5PAISA": _BRK, "CHOICEIN": _BRK,
    # Finedge: Holding Company / Stockbroking, but run as wealth & advisory
    "JMFINANCIL": _WLT, "EDELWEISS": _WLT, "MOTILALOFS": _WLT,
    # ratings (Finedge: Other Financial Services)
    "CRISIL": _CMI,
    # Finedge: Investment Company, but the business is lending
    "ABCAPITAL": ("Financial Services", "NBFC"),
    # Finedge: IT Enabled Services / Other Financial Services, business is payments
    "NPST": _FTC, "ZAGGLE": _FTC, "VEEFIN": _FTC, "GYFTR": _FTC, "RNFI": _FTC,
    # Finedge: "Gems, Jewellery And Watches" → Jewellery, but these sell or make watches
    "TIMEX": ("Consumer Durables", "Watches"),
    "ETHOSLTD": ("Consumer Durables", "Watches"),
    "KDDL": ("Consumer Durables", "Watches"),
    # Finedge sends Atul to Power Generation; it is a diversified chemicals maker
    "ATUL": ("Chemicals", "Specialty Chemicals"),
    # Finedge "Water Treatment", but these are EPC contractors (T&D, buildings, roads)
    "KEC": ("Infrastructure", "Civil Construction"),
    "NCC": ("Infrastructure", "Civil Construction"),
    # contract research / manufacturing for pharma, not health tech or hospitals
    "SYNGENE": ("Pharma", "Pharmaceuticals"),
    "ONESOURCE": ("Pharma", "Pharmaceuticals"),
    # Finedge "Power Generation": fasteners and powertrain parts for vehicles
    "SUNDRMFAST": ("Automobiles", "Auto Components"),
    # real estate was demerged; what remains is auto/precision parts and aerospace
    "RAYMOND": ("Automobiles", "Auto Components"),
}

# =========================================================
# FINANCIAL SERVICES SPLIT — display_industry → sector_group
# "Financial Services" held 14 industries (NBFCs, insurers, exchanges,
# AMCs, ...) whose prices move for different reasons, so one sector RS /
# breadth number hid all of them. Applied as the last step of every
# classification, so the maps, description rules and SYMBOL_OVERRIDES above
# keep saying "Financial Services" and only this table decides the split.
# Industries not listed (Fintech, Holding Cos, Investment Cos) stay in
# "Financial Services". Banks were already their own sector.
# =========================================================

FIN_SECTOR_SPLIT = {
    "Capital Mkt Infra":  "Capital Markets",
    "Asset Management":   "Capital Markets",
    "Wealth Mgmt":        "Capital Markets",
    "Stockbroking":       "Capital Markets",
    "NBFC":               "NBFC",
    "Housing Finance":    "NBFC",
    "Microfinance":       "NBFC",
    "Fin Institutions":   "NBFC",
    "Life Insurance":     "Insurance",
    "General Insurance":  "Insurance",
    "Insurance Broking":  "Insurance",
}


def split_fin_sector(sector_group, display_industry):
    if sector_group == "Financial Services":
        return FIN_SECTOR_SPLIT.get(display_industry, sector_group)
    return sector_group

# =========================================================
# DESCRIPTION-BASED OVERRIDES
# Scans company description for keywords
# Priority: description > sub_industry map
# NOTE: Does NOT apply to sub_industries in DESCRIPTION_OVERRIDE_EXEMPT
# =========================================================

# sub_industries vague enough that the financial description rules may
# decide the industry (see get_description_overrides)
FIN_DESC_OPEN = {"", "Other Financial Services"}

# Format: ([keywords], sector_group, display_industry)
DESCRIPTION_SECTOR_MAP = [
    (["prepaid payment", "prepaid card", "expense management platform",
      "fintech service", "digital payment", "payment solution",
      "payment gateway", "neobank", "buy now pay later", "bnpl",
      "digital lending", "peer-to-peer lending", "p2p lending"],
     "Financial Services", "Fintech"),

    (["wealth management", "portfolio management service",
      "investment advisory", "estate planning", "family office",
      "private wealth", "wealth and asset management"],
     "Financial Services", "Wealth Mgmt"),

    (["mutual fund", "alternative investment fund", "aif management",
      "asset management company", "fund management"],
     "Financial Services", "Asset Management"),

    # Insurance: broker first (a broker's description names both life and
    # general cover), then life, then general. Was one rule that set every
    # insurer — general insurers included — to "Life Insurance".
    (["insurance broker", "insurance distributor", "insurance marketplace",
      "insurance aggregator"],
     "Financial Services", "Insurance Broking"),

    (["life insurance"],
     "Financial Services", "Life Insurance"),

    (["general insurance", "health insurance", "reinsurance",
      "non-life insurance", "motor insurance"],
     "Financial Services", "General Insurance"),

    (["stockbroking", "stock broking", "equity broking",
      "commodity broking", "depository participant"],
     "Financial Services", "Stockbroking"),

    (["housing finance", "home loan", "mortgage loan"],
     "Financial Services", "Housing Finance"),

    (["microfinance", "micro finance", "self help group",
      "joint liability group"],
     "Financial Services", "Microfinance"),

    (["solar panel", "solar cell", "solar module", "photovoltaic",
      "wind turbine", "wind energy", "renewable energy developer",
      "green energy developer"],
     "Power", "Power Generation"),

    (["water treatment plant", "wastewater treatment", "sewage treatment",
      "desalination plant", "effluent treatment plant"],
     "Environmental Services", "Water Treatment"),

    (["multispecialty hospital", "hospital chain", "healthcare delivery",
      "tertiary care hospital", "hospital network"],
     "Healthcare", "Hospitals"),
]

# Format: ([keywords], [themes])
DESCRIPTION_THEME_MAP = [
    (["5g", "telecom infrastructure", "optical fibre", "fiber optic",
      "telecom tower", "cellular network", "wireless network"],
     ["Telecom & 5G"]),

    (["data center", "data centre", "artificial intelligence platform",
      "machine learning platform", "cloud infrastructure", "colocation"],
     ["Data Center & AI Infra"]),

    (["power cable", "electrical cable", "winding wire",
      "optical fibre cable", "submarine cable", "cables and wires"],
     ["Cables & Wires"]),

    (["wealth management", "asset management", "portfolio management",
      "mutual fund", "alternative investment fund"],
     ["Wealth & AMC"]),

    (["defence", "defense", "aerospace", "military", "naval vessel",
      "armament", "missile", "radar system", "unmanned aerial vehicle",
      "uav", "surveillance system"],
     ["Defence"]),

    (["solar", "wind energy", "renewable energy", "green energy",
      "clean energy", "photovoltaic", "wind turbine", "hydropower"],
     ["Renewable Energy"]),

    (["electric vehicle", " ev ", "electric mobility", "ev charging",
      "battery management", "electric bus", "electric two wheeler",
      "electric car"],
     ["EV"]),

    (["railway", "rail vikas", "metro rail", "freight corridor",
      "railway signalling", "rail coach", "railway wagon",
      "railway electrification", "locomotive", "dedicated freight"],
     ["Railways"]),

    (["stock exchange", "commodity exchange", "depository services",
      "clearing corporation", "stockbroking", "investment banking",
      "capital market services"],
     ["Capital Markets"]),

    (["semiconductor", "integrated circuit", "pcb assembly",
      "electronic manufacturing service", "chip design",
      "embedded system", "vlsi design"],
     ["Semiconductor", "Electronics Manufacturing"]),

    (["water treatment", "wastewater treatment", "sewage treatment",
      "desalination", "water purification", "effluent treatment"],
     ["Water Treatment"]),

    (["specialty chemical", "agrochemical", "fine chemical",
      "fluorochemical", "dye intermediate", "pigment manufacture",
      "performance chemical"],
     ["Specialty Chemicals"]),

    (["airline", "aviation services", "airport operations",
      "aircraft maintenance", "aerospace component", "mro service",
      "air cargo"],
     ["Aviation"]),

    (["logistics", "supply chain", "warehousing", "freight forwarding",
      "cargo", "last mile delivery", "cold chain logistics", "3pl"],
     ["Logistics"]),

    (["road construction", "highway construction", "bridge construction",
      "infrastructure project", "epc contractor", "civil engineering",
      "toll road"],
     ["Infrastructure"]),

    (["residential project", "commercial project", "real estate developer",
      "township development", "shopping mall", "office space developer"],
     ["Real Estate"]),

    (["power generation", "power distribution", "power transmission",
      "thermal power", "hydroelectric", "nuclear power", "power utility"],
     ["Power"]),

    (["pharmaceutical", "drug formulation", "api manufacturer",
      "generics", "biosimilar", "vaccine manufacturer",
      "active pharmaceutical ingredient"],
     ["Pharma"]),

    (["consumer goods", "packaged food", "personal care product",
      "household product", "fast moving consumer"],
     ["FMCG"]),

    (["quick service restaurant", "food delivery platform",
      "fashion retail", "retail chain", "e-commerce platform",
      "consumer brand"],
     ["Consumption"]),

    (["public sector bank", "nationalised bank", "government owned bank"],
     ["PSU Banks"]),

    (["hotel chain", "hospitality company", "luxury hotel",
      "hotel management", "resort operations"],
     ["Hotels"]),

    (["life insurance", "general insurance", "health insurance",
      "reinsurance", "insurance company"],
     ["Insurance"]),

    (["prepaid", "payment solution", "fintech", "digital payment",
      "neobank", "digital lending", "expense management"],
     ["Capital Markets"]),
]

# =========================================================
# THEMES (manual symbol list — fallback/supplement)
# =========================================================

_THEME_SYMBOLS = {
    "Defence": ['HAL','BEL','BDL','MAZDOCK','GRSE','COCHINSHIP','PARAS','DATAPATTNS','IDEAFORGE','ZENTEC','ASTRAMICRO','AVANTEL','MTARTECH','SOLARINDS','BEML','SWANDEF','ROSSTECH','AXISCADES','MIDHANI','NIBE','SIKA','AEQUS','APOLLO','UNIMECH','DCXINDIA'],
    "Railways": ['RVNL','IRFC','IRCON','RAILTEL','RITES','IRCTC','TITAGARH','TEXRAIL','JWL','KERNEX','BEML','HFCL','NRAIL','TRANSRAILL','E2ERAIL'],
    "Power": ['NTPC','POWERGRID','NHPC','SJVN','NLCINDIA','JSWENERGY','TATAPOWER','TORNTPOWER','ADANIGREEN','ADANIPOWER','KEC','CGPOWER','CESC','RECLTD','PFC','IREDA','JPPOWER','RPOWER'],
    "Renewable Energy": ['SUZLON','INOXWIND','WAAREEENER','PREMIERENE','KPIGREEN','BORORENEW','WEBELSOLAR','NTPCGREEN','JSWENERGY','ACMESOLAR','ADANIGREEN','IREDA','TATAPOWER','SJVN','GENSOL'],
    "Data Center & AI Infra": ['ANANTRAJ','NETWEB','BBOX','TATACOMM','STLTECH','HFCL','TEJASNET','POLYCAB','KEI','SCHNEIDER','ABB','SIEMENS','BLUESTARCO','VOLTAS','CMSINFO','RATEGAIN','KPITTECH','PERSISTENT','LTTS','TATAELXSI'],
    "Telecom & 5G": ['BHARTIARTL','HFCL','TEJASNET','ITI','STLTECH','TATACOMM','INDUSTOWER','IDEA','ROUTE','TANLA','ONMOBILE','VINDHYATEL','GTPL','TTML','MTNL'],
    "EV": ['TMPV','OLECTRA','EXIDEIND','ARE&M','SONACOMS','MOTHERSON','GREAVESCOT','JBMA','WARDINMOBI','LUMAXIND','CRAFTSMAN','TVSMOTOR','BAJAJ-AUTO'],
    "Electronics Manufacturing": ['DIXON','KAYNES','SYRMA','PGEL','MOSCHIP','ASMTECH','DCXINDIA','CYIENTDLM','AMBER','AVALON','CENTUM','VSSL','SANSERA','CGPOWER','APARINDS'],
    "Capital Markets": ['BSE','MCX','CDSL','NSDL','CAMS','KFINTECH','ANGELONE','MOTILALOFS','360ONE','NUVAMA','GROWW','5PAISA','GEOJITFSL','EMKAY','ANANDRATHI','IEX','ICRA','CARERATING'],
    "Water Treatment": ['IONEXCHANG','THERMAX','JASH','WPIL','EMSLIMITED','WABAG','TRIVENI'],
    "Specialty Chemicals": ['DEEPAKNTR','SRF','NAVINFLUOR','PIIND','AETHER','FINEORG','VINATIORGA','CLEAN','AARTIIND','GALAXYSURF','SUDARSCHEM','ROSSARI','ALKYLAMINE','TATACHEM','NOCIL','ATUL','PIDILITIND','FLUOROCHEM'],
    "Cables & Wires": ['POLYCAB','KEI','FINCABLES','RRKABEL','APARINDS','HAVELLS','UNIVCABLES','VINDHYATEL','STLTECH','HFCL'],
    "PSU Banks": ['SBIN','BANKBARODA','PNB','CANBK','UNIONBANK','INDIANB','BANKINDIA','CENTRALBK','MAHABANK','UCOBANK','IOB','J&KBANK'],
    "Real Estate": ['DLF','LODHA','GODREJPROP','OBEROIRLTY','PRESTIGE','ANANTRAJ','PHOENIXLTD','BRIGADE','SOBHA','MAHLIFE','KOLTEPATIL','SUNTECK','NESCO','ASHIANA'],
    "Infrastructure": ['LT','NBCC','NCC','KNRCON','PNCINFRA','IRB','ASHOKA','HGINFRA','HCC','JSWINFRA','CAPACITE','GRINFRA','RVNL'],
    "Pharma": ['SUNPHARMA','CIPLA','DIVISLAB','DRREDDY','MANKIND','LUPIN','TORNTPHARM','AUROPHARMA','ALKEM','ZYDUSLIFE','IPCALAB','GLENMARK','BIOCON','LAURUSLABS','AJANTPHARM','GRANULES','ERIS','JBCHEPHARM','CAPLIPOINT'],
    "FMCG": ['ITC','HINDUNILVR','NESTLEIND','VBL','DABUR','BRITANNIA','TATACONSUM'],
    "Consumption": ['TITAN','TRENT','DMART','ZOMATO','SWIGGY','EASEMYTRIP','NYKAA','MANYAVAR','JUBLFOOD','DEVYANI','WESTLIFE','RELAXO','CAMPUS','SAFARI'],
    "Logistics": ['CONCOR','ALLCARGO','TCI','DELHIVERY','BLUEDART','ADANIPORTS','MAHLOG','TVSSCS','AEGISLOG','VRLLOG','SNOWMAN','GATEWAY'],
    "Aviation": ['INDIGO','SPICEJET','TAALENT','GMRAIRPORT','GMRP&UI','AIAENG','BLUEDART'],
    "Hotels": ['INDHOTEL','LEMONTREE','EIHOTEL','CHALET','TAJGVK'],
    "Insurance": ['HDFCLIFE','SBILIFE','ICICIPRULI','LICI','GICRE','NIACL','STARHEALTH','GODIGIT','BAJAJFINSV'],
    "Wealth & AMC": ['NAM-INDIA','360ONE','NUVAMA','MOTILALOFS','HDFCAMC','ICICIAMC','ABSLAMC','UTIAMC','CRAMC','ANGELONE','ANANDRATHI','GEOJITFSL','5PAISA','EMKAY'],
    "Semiconductor": ['CGPOWER','MOSCHIP','SAGILITY','RIR','TATAELXSI','ASMTECH','KAYNES','SYRMA','AVALON','CENTUM','PGEL','VEDL','SASKEN','INTELLECT','HCLTECH'],
}

# Build reverse: symbol → [themes]
SYMBOL_THEMES: dict[str, list[str]] = {}
for _theme, _syms in _THEME_SYMBOLS.items():
    for _sym in dict.fromkeys(_syms):
        SYMBOL_THEMES.setdefault(_sym, []).append(_theme)

# =========================================================
# CLASSIFICATION HELPERS
# =========================================================

def get_description_overrides(description: str, profile: dict = None):
    """
    Extract sector_group, display_industry, themes from description.

    If the stock's sub_industry is in DESCRIPTION_OVERRIDE_EXEMPT (e.g. banks,
    or an established metals/mining sub_industry), sector_group and
    display_industry overrides are skipped — the sub_industry map already
    gives the correct values, and letting description keywords (like an
    ancillary "Wind Energy" captive-power segment) override it would
    misclassify the whole company. Themes are still extracted from
    description for all stocks.
    """
    if not description:
        return None, None, []

    desc = description.lower()

    # Always extract themes regardless of exempt status
    themes = []
    for keywords, theme_list in DESCRIPTION_THEME_MAP:
        if any(kw in desc for kw in keywords):
            for t in theme_list:
                if t not in themes:
                    themes.append(t)

    # Skip sector/industry override for exempt sub_industries
    if profile:
        sub_ind = (profile.get("sub_industry") or "").strip()
        if sub_ind in DESCRIPTION_OVERRIDE_EXEMPT:
            return None, None, themes

    sector_group = None
    display_industry = None

    # Financial keyword rules ("mutual fund", "life insurance", "home loan",
    # "wealth management", ...) appear in descriptions of many companies that
    # are not in that business: a cement group with an AMC arm (GRASIM), a
    # battery maker that once owned a life insurer (EXIDEIND), NBFCs with a
    # housing book, holding companies. So they may only decide when Finedge
    # gave no sub_industry or a vague one (FIN_DESC_OPEN). A financial
    # sub_industry also keeps out the non-financial rules (solar, water, ...).
    sub_ind = ((profile or {}).get("sub_industry") or "").strip()
    fin_sub = SECTOR_GROUP_MAP.get(sub_ind) == "Financial Services"

    for keywords, sg, di in DESCRIPTION_SECTOR_MAP:
        fin_rule = sg == "Financial Services"
        if fin_rule and sub_ind not in FIN_DESC_OPEN:
            continue
        if not fin_rule and fin_sub:
            continue
        if any(kw in desc for kw in keywords):
            sector_group = sg
            display_industry = di
            break

    return sector_group, display_industry, themes


def get_sector_group(profile: dict) -> str:
    for field in ["sub_industry", "industry", "sector"]:
        value = (profile.get(field) or "").strip()
        if value in SECTOR_GROUP_MAP:
            return SECTOR_GROUP_MAP[value]
    return profile.get("sector", "Other")


def get_display_industry(profile: dict) -> str:
    for field in ["sub_industry", "industry", "sector"]:
        value = (profile.get(field) or "").strip()
        if value in INDUSTRY_MAP:
            return INDUSTRY_MAP[value]
    return (profile.get("sub_industry") or profile.get("sector") or "Other")


def classify(symbol: str, profile: dict) -> tuple[str, str, list[str]]:
    """
    Returns (sector_group, display_industry, themes)
    Priority: description keywords > sub_industry map
    Exception: sub_industries in DESCRIPTION_OVERRIDE_EXEMPT always use
               the sub_industry map for sector_group and display_industry.
    Final say: SYMBOL_OVERRIDES (sector_group, display_industry) by symbol,
    then split_fin_sector() turns "Financial Services" into Capital Markets /
    NBFC / Insurance by display_industry.
    Themes: description keywords + manual symbol list (merged, deduplicated)
    """
    description = profile.get("description", "")

    # Pass profile so exempt sub_industries are handled correctly
    desc_sg, desc_di, desc_themes = get_description_overrides(description, profile)

    sector_group     = desc_sg or get_sector_group(profile)
    display_industry = desc_di or get_display_industry(profile)

    # Symbol overrides win over everything above
    if symbol in SYMBOL_OVERRIDES:
        sector_group, display_industry = SYMBOL_OVERRIDES[symbol]

    # Financial Services → Capital Markets / NBFC / Insurance / (rest)
    sector_group = split_fin_sector(sector_group, display_industry)

    # Themes: manual list only (description themes removed per original design)
    all_themes = SYMBOL_THEMES.get(symbol, [])

    return sector_group, display_industry, all_themes

# =========================================================
# HEADERS
# =========================================================

HEADERS = {"User-Agent": "Mozilla/5.0"}

WORKER_HEADERS = {
    "X-Secret-Token": WORKER_TOKEN,
    "Content-Type": "application/json",
}

PROFILE_URL = "https://data.finedgeapi.com/api/v1/company-profile"
QUOTE_URL   = "https://data.finedgeapi.com/api/v2/quote"

# =========================================================
# R2 HELPERS
# =========================================================

async def r2_download(client, filename):
    url = f"{WORKER_URL}/{filename}"
    r = await client.get(url, headers=WORKER_HEADERS, timeout=120)
    if r.status_code != 200:
        raise RuntimeError(f"{filename} download failed")
    return r.json()


async def r2_upload(client, filename, data):
    url = f"{WORKER_URL}?file={filename}"
    r = await client.post(
        url,
        headers=WORKER_HEADERS,
        content=json.dumps(data).encode(),
        timeout=120,
    )
    if r.status_code != 200:
        raise RuntimeError(f"{filename} upload failed")
    print(f"✅ Uploaded {filename}")

# =========================================================
# PROFILE FETCH
# =========================================================

async def fetch_profile(client, symbol, semaphore):
    """
    Returns (profile_or_None, definitive).
    definitive=True  → Finedge gave a real answer (200, or a hard non-200
                       like 404) — safe to cache the result.
    definitive=False → retries exhausted on network / 429 / 5xx — transient,
                       do NOT overwrite the existing cache entry.
    """
    async with semaphore:
        for attempt in range(RETRY):
            await asyncio.sleep(RATE_DELAY)
            try:
                r = await client.get(
                    f"{PROFILE_URL}/{symbol}",
                    params={"token": FINEDGE_TOKEN},
                    timeout=60,
                )
            except Exception as e:
                print(f"{symbol} Network Error: {e}")
                await asyncio.sleep(2 ** attempt)
                continue

            if r.status_code == 429:
                print(f"{symbol} -> 429")
                await asyncio.sleep(15)
                continue
            # 502/503/504 are typically transient gateway/server hiccups —
            # retry with increasing backoff instead of giving up immediately.
            if r.status_code in (502, 503, 504):
                print(f"{symbol} -> {r.status_code} (retrying, attempt {attempt + 1}/{RETRY})")
                await asyncio.sleep(5 * (attempt + 1))
                continue
            if r.status_code != 200:
                print(f"{symbol} -> HTTP {r.status_code}")
                return None, True
            try:
                data = r.json()
            except Exception:
                return None, True
            return (data if isinstance(data, dict) and data else None), True
    return None, False

# =========================================================
# LIVE MARKET CAP (quote API)
# =========================================================

async def fetch_live_market_caps(client) -> dict[str, float]:
    """
    symbol → market cap (₹ Cr) for the full universe in ONE quote call.
    Symbols missing from the response or with market_cap <= 0 are simply
    absent — process_stock() then falls back to master.json's market_cap_cr.
    Any failure → {} (whole run falls back to master.json, never crashes).
    """
    data = {}
    for attempt in range(RETRY):
        try:
            r = await client.get(QUOTE_URL, params={"token": FINEDGE_TOKEN}, timeout=180)
        except Exception as e:
            print(f"  quote Network Error: {e}")
            await asyncio.sleep(2 ** attempt)
            continue
        if r.status_code == 429:
            print("  quote -> 429")
            await asyncio.sleep(15)
            continue
        if r.status_code in (502, 503, 504):
            print(f"  quote -> {r.status_code} (retrying, attempt {attempt + 1}/{RETRY})")
            await asyncio.sleep(5 * (attempt + 1))
            continue
        if r.status_code != 200:
            print(f"  quote -> HTTP {r.status_code}")
            break
        try:
            data = r.json()
        except Exception:
            print("  quote -> invalid JSON")
        break

    if not isinstance(data, dict):
        data = {}

    mcaps: dict[str, float] = {}
    for sym, q in data.items():
        if not isinstance(q, dict):
            continue
        try:
            mc = float(q.get("market_cap") or 0)
        except (TypeError, ValueError):
            continue
        if mc > 0:
            mcaps[sym] = mc
    return mcaps

# =========================================================
# PROFILE CACHE HELPERS
# =========================================================

def has_classification(profile) -> bool:
    return bool(
        profile and (
            (profile.get("sector") or "").strip()
            or (profile.get("industry") or "").strip()
            or (profile.get("sub_industry") or "").strip()
        )
    )


def slim_profile(profile: dict) -> dict:
    return {k: profile.get(k) for k in PROFILE_CACHE_FIELDS}


def _age_days(entry: dict, today: date) -> int:
    try:
        return (today - date.fromisoformat(entry.get("fetched_at", ""))).days
    except (TypeError, ValueError):
        return 10**6   # unknown date → treat as very old


def needs_fetch(entry, is_ipo: bool, today: date) -> bool:
    if FORCE_REFRESH or not entry:
        return True
    profile = entry.get("profile")
    age     = _age_days(entry, today)
    if profile is None:
        # Finedge had no profile last time. IPOs get retried daily (their
        # profile usually appears within days); others every few days.
        return is_ipo or age >= MISSING_RETRY_DAYS
    if not has_classification(profile):
        return True
    if PROFILE_MAX_AGE_DAYS > 0 and age >= PROFILE_MAX_AGE_DAYS:
        return True
    return False

# =========================================================
# PROCESS STOCK
# =========================================================

def process_stock(stock, profile, live_mcap, fundamentals: dict, ipo_industry_map: dict):
    """
    profile   : cached (or just-fetched) Finedge company-profile, or None
    live_mcap : market cap in ₹ Cr from the quote API, or None
    """
    symbol = stock["symbol"]
    is_ipo_source = stock.get("source") == "ipo"

    master_mcap = stock.get("market_cap_cr")

    # Market cap priority: live quote API → master.json. Profile's own
    # market_cap is NOT used any more (stale, and no longer cached).
    market_cap = float(live_mcap) if live_mcap else float(master_mcap or 0)

    # Does the profile actually carry usable classification data? Finedge
    # sometimes returns a profile shell for freshly-listed stocks with
    # sector/industry/sub_industry all blank.
    profile_has_classification = has_classification(profile)

    # ── IPO-sourced stocks: never filter on market cap ──
    # market_cap_cr sits at 0 in master.json for freshly-injected IPO rows
    # (no shares-outstanding data yet at injection time), and Finedge's own
    # profile.market_cap can also read 0 for the first several days even
    # once sector/industry data itself is populated (see MANIPALHOS: sector
    # + sub_industry were correct, market_cap was still 0). Filtering on an
    # unreliable field would just re-create the original drop bug. A real
    # market cap will show up in master.json on its own once NSE/BSE
    # propagate shares-outstanding data — this script doesn't compute it.
    if is_ipo_source:
        if not profile or not profile_has_classification:
            # No profile yet, or profile has no usable sector/industry —
            # fall back to the IPO tracker's own (smaller) industry
            # taxonomy so the stock isn't dumped into "Unclassified" for
            # no reason when we actually know its industry.
            ipo_industry = ipo_industry_map.get(stock.get("isin") or "", "")
            mapped = IPO_TRACKER_INDUSTRY_MAP.get(ipo_industry)

            if mapped:
                sector_group, display_industry = mapped
                sector_group = split_fin_sector(sector_group, display_industry)
                print(f"⚠ {symbol} | no Finedge classification yet — using IPO tracker industry "
                      f"'{ipo_industry}' → {sector_group} / {display_industry}")
            else:
                sector_group, display_industry = "Unclassified", "Unclassified"
                reason = "no profile" if not profile else "profile has no sector/industry/sub_industry"
                print(f"⚠ {symbol} | {reason}, no IPO tracker industry match either — kept as Unclassified")

            return {
                "symbol":           symbol,
                "name":             stock.get("name"),
                "exchange":         stock.get("exchange"),
                # BSE-exclusive stocks (from bse.json) carry a "trading_symbol"
                # from Upstox when Finedge's own "symbol" was blank and fell
                # back to the numeric bse_code — without this, the frontend
                # has nothing but that numeric code to display. None for NSE
                # stocks (master.json doesn't carry this field), which is
                # fine since the frontend should fall back to "symbol" then.
                "trading_symbol":   stock.get("trading_symbol"),
                "market_cap_cr":    market_cap,
                "macro_sector":     (profile or {}).get("macro_sector"),
                "sector_group":     sector_group,
                "display_industry": display_industry,
                "sector":           (profile or {}).get("sector"),
                "industry":         (profile or {}).get("industry"),
                "sub_industry":     (profile or {}).get("sub_industry"),
                "bse_code":         (profile or {}).get("bse_code"),
                "nse_code":         (profile or {}).get("nse_code"),
                "consolidated_ind": stock.get("consolidated_ind", False),
                "themes":           [],
            }
        # else: profile exists AND has real classification data — fall
        # through to the normal path below, just skipping the mcap filter.

    elif not profile:
        # Non-IPO stock with no Finedge profile at all — unchanged from
        # original behaviour, this is a genuine "we don't know what this
        # is" case, not a freshly-listed-stock data lag.
        print(f"✗ {symbol} | profile fail")
        return None

    if not is_ipo_source and market_cap < MIN_MARKET_CAP_CR:
        print(f"✗ {symbol} | market cap < {MIN_MARKET_CAP_CR}cr")
        return None

    # Store profile in fundamentals dict (for fundamental.json)
    fundamentals[symbol] = {
        "symbol":      symbol,
        "name":        profile.get("name"),
        "description": profile.get("description", ""),
        "website":     profile.get("website", ""),
        "bse_code":    profile.get("bse_code"),
        "nse_code":    profile.get("nse_code"),
        "macro_sector":profile.get("macro_sector"),
        "sector":      profile.get("sector"),
        "industry":    profile.get("industry"),
        "sub_industry":profile.get("sub_industry"),
        "market_cap":  market_cap,
    }

    sector_group, display_industry, themes = classify(symbol, profile)

    print(f"✓ {symbol} | {market_cap:.0f}cr | {sector_group} | {display_industry}")

    return {
        "symbol":           symbol,
        "name":             stock.get("name"),
        "exchange":         stock.get("exchange"),
        # See comment on the IPO-fallback return above — carries the real
        # BSE trading symbol through for display when "symbol" itself is a
        # numeric bse_code fallback. None for NSE stocks.
        "trading_symbol":   stock.get("trading_symbol"),
        "market_cap_cr":    market_cap,
        "macro_sector":     profile.get("macro_sector"),
        "sector_group":     sector_group,
        "display_industry": display_industry,
        "sector":           profile.get("sector"),
        "industry":         profile.get("industry"),
        "sub_industry":     profile.get("sub_industry"),
        "bse_code":         profile.get("bse_code"),
        "nse_code":         profile.get("nse_code"),
        "consolidated_ind": stock.get("consolidated_ind", False),
        "themes":           themes,
    }

# =========================================================
# MAIN
# =========================================================

async def main():
    semaphore   = asyncio.Semaphore(CONCURRENCY)
    fundamentals: dict = {}

    async with httpx.AsyncClient(headers=HEADERS) as client:

        print("\nDownloading master.json...")
        master = await r2_download(client, "master.json")
        print(f"Loaded {len(master)} stocks")

        print("\nDownloading bse.json (BSE-exclusive stocks)...")
        bse_only = await r2_download(client, BSE_INPUT_FILE)
        if not isinstance(bse_only, list):
            print("  ⚠️  bse.json missing/empty — proceeding with NSE-only universe this run")
            bse_only = []
        else:
            print(f"Loaded {len(bse_only)} BSE-exclusive stocks")

        # Combine both universes into one input list. process_stock() already
        # works generically off whatever fields a stock dict has (symbol,
        # name, exchange, market_cap_cr, consolidated_ind, optional source/
        # isin), so BSE-exclusive entries flow through the exact same
        # profile-fetch + classify() path as NSE ones — no separate code path
        # needed. Safety de-dupe by symbol (NSE first) in case a stock ever
        # shows up in both, even though bse.json is built to exclude anything
        # with an nse_code.
        combined_input = list(master)
        seen_symbols   = {s.get("symbol") for s in master}
        skipped_dupe   = 0
        for s in bse_only:
            sym = s.get("symbol")
            if sym in seen_symbols:
                skipped_dupe += 1
                continue
            combined_input.append(s)
            seen_symbols.add(sym)
        if skipped_dupe:
            print(f"  ⚠️  Skipped {skipped_dupe} BSE-exclusive symbol(s) already present in master.json")
        print(f"Combined universe: {len(combined_input)} stocks ({len(master)} NSE + {len(combined_input) - len(master)} BSE-exclusive)")

        print("\nDownloading ipo_data.json (fallback classification for fresh IPOs)...")
        ipo_industry_map: dict = {}
        try:
            ipo_data = await r2_download(client, IPO_DATA_FILE)
            if ipo_data and "ipos" in ipo_data:
                for ipo in ipo_data["ipos"]:
                    isin = (ipo.get("isin") or "").strip()
                    industry = (ipo.get("industry") or "").strip()
                    if isin and industry:
                        ipo_industry_map[isin] = industry
                print(f"  📋 ISIN → industry lookup built : {len(ipo_industry_map)} entries")
            else:
                print("  ⚠️  ipo_data.json missing/empty — IPO fallback classification unavailable this run")
        except Exception as e:
            print(f"  ⚠️  Could not load ipo_data.json: {e} — IPO fallback classification unavailable this run")

        # ── Profile cache ──
        print(f"\nDownloading {PROFILE_CACHE_FILE}...")
        try:
            profile_cache = await r2_download(client, PROFILE_CACHE_FILE)
            if not isinstance(profile_cache, dict):
                profile_cache = {}
        except Exception as e:
            print(f"  ⚠️  No usable profile cache ({e}) — first run, fetching all profiles")
            profile_cache = {}
        print(f"  📦 Cached profiles: {len(profile_cache)}")

        # Prune delisted / dropped-from-universe symbols
        universe_syms = {s["symbol"] for s in combined_input}
        pruned = len(profile_cache)
        profile_cache = {k: v for k, v in profile_cache.items() if k in universe_syms}
        pruned -= len(profile_cache)
        if pruned:
            print(f"  🧹 Pruned {pruned} symbol(s) no longer in universe")

        today    = date.today()
        to_fetch = [
            s for s in combined_input
            if needs_fetch(profile_cache.get(s["symbol"]), s.get("source") == "ipo", today)
        ]
        if FORCE_REFRESH:
            print("  🔁 FORCE_REFRESH=1 — refetching every profile")
        print(f"  🌐 Profiles to fetch from Finedge: {len(to_fetch)} / {len(combined_input)}")

        # ── Fetch only the profiles that need it ──
        fetched_ok = fetched_missing = fetched_transient = 0
        for i in range(0, len(to_fetch), BATCH_SIZE):
            batch = to_fetch[i:i + BATCH_SIZE]
            outs  = await asyncio.gather(*(fetch_profile(client, s["symbol"], semaphore) for s in batch))
            for s, (profile, definitive) in zip(batch, outs):
                sym = s["symbol"]
                if profile:
                    profile_cache[sym] = {"profile": slim_profile(profile), "fetched_at": today.isoformat()}
                    fetched_ok += 1
                elif definitive:
                    # Finedge genuinely has no profile. Don't clobber an older
                    # good profile (e.g. periodic refresh hit a one-off 404).
                    old = profile_cache.get(sym)
                    if old and old.get("profile"):
                        old["fetched_at"] = today.isoformat()
                    else:
                        profile_cache[sym] = {"profile": None, "fetched_at": today.isoformat()}
                    fetched_missing += 1
                else:
                    fetched_transient += 1   # keep existing entry as-is, retry next run
            print(f"  Fetched {min(i + BATCH_SIZE, len(to_fetch))}/{len(to_fetch)}")
            await asyncio.sleep(2)
        if to_fetch:
            print(f"  ✓ ok: {fetched_ok} | ✗ no profile: {fetched_missing} | ⚠ transient fail: {fetched_transient}")

        # ── Live market caps (quote API) ──
        print("\nFetching live market caps (quote API)...")
        live_mcaps = await fetch_live_market_caps(client)
        if not live_mcaps:
            print("  ⚠️  Quote API gave no market caps — using master.json market_cap_cr for all")
        matched = sum(1 for s in combined_input if s["symbol"] in live_mcaps)
        print(f"  💹 Live mcap for {matched} / {len(combined_input)} symbols "
              f"(rest fall back to master.json)")

        # ── Classify (no network — all from cache) ──
        results = [
            process_stock(
                stock,
                (profile_cache.get(stock["symbol"]) or {}).get("profile"),
                live_mcaps.get(stock["symbol"]),
                fundamentals,
                ipo_industry_map,
            )
            for stock in combined_input
        ]

        classification = [x for x in results if x]
        classification.sort(key=lambda x: x["market_cap_cr"], reverse=True)

        nse_final = sum(1 for x in classification if x.get("exchange") == "NSE")
        bse_final = sum(1 for x in classification if x.get("exchange") == "BSE")

        print("\n=== SUMMARY ===")
        print(f"✓ Final Stocks : {len(classification)}  (NSE: {nse_final}, BSE-exclusive: {bse_final})")
        print(f"✗ Removed      : {len(combined_input) - len(classification)}")

        # Upload both files
        await r2_upload(client, OUTPUT_FILE, classification)
        await r2_upload(client, FUNDAMENTAL_FILE, list(fundamentals.values()))
        await r2_upload(client, PROFILE_CACHE_FILE, profile_cache)

        print(f"\n🎉 Done! classification.json + fundamental.json + {PROFILE_CACHE_FILE} uploaded")


if __name__ == "__main__":
    asyncio.run(main())
