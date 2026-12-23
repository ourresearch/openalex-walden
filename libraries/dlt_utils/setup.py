# setup.py

from setuptools import setup, find_packages

setup(
    name="openalex-dlt-utils",  # The name of your package (pip installable name)
    version="0.3.63",            # Your package version, always increment as you make changes due to caching
    author="Casey Meyer",
    description="Shared utilities for OpenAlex DLT pipelines",
    packages=find_packages(),   # This will find your 'utils' package and any sub-packages
                                # It looks for directories with __init__.py
    package_data={"openalex.dlt": ["line_break_pairs.tsv.gz", "soft_hyphen_compounds.tsv.gz"]},  # oxjob #2729 tables
    install_requires=[
        "nameparser==2.1.0",
        "py3langid==0.4.0",      # title_language (oxjob #1965): pinned, its answers change with the version (0.2.2: 604 of 681 right, not 646). Needs numpy 2: fine on the CURRENT pipelines and serverless environment 4
        "pandas>=1.5.3",         # Required by Pandas UDFs implicitly
        "databricks-sdk>=0.20.0"
    ],
    classifiers=[
        "Programming Language :: Python :: 3",
        "Operating System :: OS Independent",
    ],
    python_requires='>=3.9'
)