from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="pyflow-engine",
    version="0.1.0",
    author="PyFlow Contributors",
    description="A distributed big data processing engine for educational and research use",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/pyflow/pyflow-engine",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Intended Audience :: Education",
        "Topic :: System :: Distributed Computing",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "flask>=3.0.0",
        "flask-cors>=4.0.0",
        "requests>=2.31.0",
        "pandas>=2.1.0",
        "pyarrow>=14.0.0",
        "numpy>=1.26.0",
        "psutil>=5.9.0",
        "msgpack>=1.0.0",
        "pyyaml>=6.0.0",
        "click>=8.1.0",
        "werkzeug>=3.0.0",
    ],
    entry_points={
        "console_scripts": [
            "pyflow-master=pyflow.cluster.master:main",
            "pyflow-worker=pyflow.cluster.worker:main",
            "pyflow-dashboard=pyflow.monitoring.dashboard:main",
        ],
    },
)
