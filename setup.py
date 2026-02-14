"""
Oracle EBS + Gemini Enterprise Integration
Setup configuration
"""

from setuptools import setup, find_packages
from pathlib import Path

# Read README
readme_file = Path(__file__).parent / "README.md"
long_description = readme_file.read_text() if readme_file.exists() else ""

# Read requirements
requirements_file = Path(__file__).parent / "requirements.txt"
requirements = []
if requirements_file.exists():
    requirements = [
        line.strip()
        for line in requirements_file.read_text().splitlines()
        if line.strip() and not line.startswith("#")
    ]

setup(
    name="oracle-ebs-gemini-integration",
    version="1.0.0",
    author="Your Name",
    author_email="your.email@example.com",
    description="Production-ready integration for querying Oracle EBS using Google Gemini with RAG",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/oracle-ebs-gemini-integration",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: Apache Software License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Topic :: Database",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
    python_requires=">=3.10",
    install_requires=requirements,
    extras_require={
        "dev": [
            "pytest>=7.4.3",
            "pytest-asyncio>=0.21.1",
            "pytest-cov>=4.1.0",
            "black>=23.12.0",
            "flake8>=6.1.0",
            "mypy>=1.7.1",
        ],
        "docs": [
            "sphinx>=7.2.6",
            "sphinx-rtd-theme>=2.0.0",
        ],
        "api": [
            "fastapi>=0.104.1",
            "uvicorn[standard]>=0.24.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "oracle-ebs-extract=scripts.extract_schema:main",
            "oracle-ebs-populate-rag=scripts.populate_rag:main",
            "oracle-ebs-test=scripts.test_connection:main",
        ],
    },
    include_package_data=True,
    package_data={
        "": ["*.yaml", "*.json", "*.md"],
    },
    project_urls={
        "Bug Reports": "https://github.com/yourusername/oracle-ebs-gemini-integration/issues",
        "Source": "https://github.com/yourusername/oracle-ebs-gemini-integration",
        "Documentation": "https://github.com/yourusername/oracle-ebs-gemini-integration/tree/main/docs",
    },
)
