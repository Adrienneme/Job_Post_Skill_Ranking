"""
skills.py
The list of tech skills and the code that finds them in a job posting.

This file is NOT an MPI program. analyzer.py imports it and calls find_skills().

How matching works:
- Each skill has a list of ways it can be written (aliases).
- SKILLS: matched without caring about upper or lower case.
- SKILLS_EXACT_CASE: matched with exact upper/lower case, because the
  lowercase word is also a normal English word ("excel at", "react quickly").
- A skill is counted once per posting, even if it appears many times.

To add a skill, add a line to one of the two dictionaries.
"""

import re

# ---------------------------------------------------------------------------
# Skills matched without caring about case. Write the aliases in lowercase.
# ---------------------------------------------------------------------------
SKILLS = {
    # Programming languages
    "Python": ["python"],
    "Java": ["java"],
    "JavaScript": ["javascript", "ecmascript"],
    "TypeScript": ["typescript"],
    "C++": ["c++", "cpp"],
    "C#": ["c#", "c sharp"],
    "Go": ["golang"],
    "Kotlin": ["kotlin"],
    "PHP": ["php"],
    "Ruby": ["ruby"],
    "Scala": ["scala"],
    "MATLAB": ["matlab"],
    "Perl": ["perl"],
    "Dart": ["dart"],
    "Objective-C": ["objective-c"],
    "Bash": ["bash", "shell scripting"],
    "PowerShell": ["powershell"],
    "SQL": ["sql"],
    "VBA": ["vba"],

    # Web front end
    "HTML": ["html", "html5"],
    "CSS": ["css", "css3"],
    "Angular": ["angular", "angularjs"],
    "Vue.js": ["vue", "vue.js", "vuejs"],
    "Next.js": ["next.js", "nextjs"],
    "jQuery": ["jquery"],
    "Tailwind CSS": ["tailwind"],
    "Bootstrap": ["bootstrap"],
    "Sass": ["sass", "scss"],
    "Redux": ["redux"],

    # Back end and APIs
    "Node.js": ["node.js", "nodejs", "node js"],
    "Express.js": ["express.js", "expressjs"],
    "Django": ["django"],
    "FastAPI": ["fastapi"],
    "Spring Boot": ["spring boot", "spring framework", "spring mvc"],
    ".NET": [".net", "dotnet", ".net core"],
    "ASP.NET": ["asp.net"],
    "Laravel": ["laravel"],
    "Ruby on Rails": ["ruby on rails"],
    "GraphQL": ["graphql"],
    "REST API": ["rest api", "rest apis", "restful"],
    "Microservices": ["microservices", "microservice"],

    # Databases
    "MySQL": ["mysql"],
    "PostgreSQL": ["postgresql", "postgres"],
    "SQL Server": ["sql server", "mssql", "ms sql"],
    "Oracle Database": ["oracle database", "oracle db", "oracle sql"],
    "PL/SQL": ["pl/sql"],
    "MongoDB": ["mongodb", "mongo"],
    "Redis": ["redis"],
    "SQLite": ["sqlite"],
    "NoSQL": ["nosql"],
    "Cassandra": ["cassandra"],
    "DynamoDB": ["dynamodb"],
    "Elasticsearch": ["elasticsearch"],
    "Firebase": ["firebase"],
    "Snowflake": ["snowflake"],
    "BigQuery": ["bigquery"],

    # Data and business intelligence
    "Power BI": ["power bi", "powerbi"],
    "Tableau": ["tableau"],
    "Looker": ["looker"],
    "Pandas": ["pandas"],
    "NumPy": ["numpy"],
    "Matplotlib": ["matplotlib"],
    "PySpark": ["pyspark"],
    "Hadoop": ["hadoop"],
    "Airflow": ["airflow"],
    "ETL": ["etl"],
    "Data Warehousing": ["data warehouse", "data warehousing"],
    "dbt": ["dbt"],
    "Kafka": ["kafka"],
    "SAS": ["sas"],
    "SPSS": ["spss"],
    "Google Analytics": ["google analytics"],

    # Machine learning and AI
    "Machine Learning": ["machine learning"],
    "Deep Learning": ["deep learning"],
    "TensorFlow": ["tensorflow"],
    "PyTorch": ["pytorch"],
    "scikit-learn": ["scikit-learn", "sklearn", "scikit learn"],
    "Keras": ["keras"],
    "NLP": ["nlp", "natural language processing"],
    "Computer Vision": ["computer vision"],
    "OpenCV": ["opencv"],
    "LLM": ["llm", "llms", "large language model", "large language models"],
    "Generative AI": ["generative ai", "genai", "gen ai"],

    # Cloud
    "AWS": ["aws", "amazon web services"],
    "Azure": ["azure"],
    "Google Cloud": ["gcp", "google cloud"],

    # DevOps and tools
    "Docker": ["docker"],
    "Kubernetes": ["kubernetes", "k8s"],
    "Terraform": ["terraform"],
    "Ansible": ["ansible"],
    "Jenkins": ["jenkins"],
    "CI/CD": ["ci/cd", "ci cd", "continuous integration"],
    "GitHub Actions": ["github actions"],
    "Git": ["git"],
    "GitHub": ["github"],
    "GitLab": ["gitlab"],
    "Jira": ["jira"],
    "Linux": ["linux"],
    "Unix": ["unix"],
    "Nginx": ["nginx"],

    # Testing
    "Selenium": ["selenium"],
    "Cypress": ["cypress"],
    "Jest": ["jest"],
    "JUnit": ["junit"],
    "Pytest": ["pytest"],
    "Postman": ["postman"],

    # Mobile
    "Android": ["android"],
    "iOS": ["ios"],
    "Flutter": ["flutter"],
    "React Native": ["react native"],

    # Security, design and other tech
    "Cybersecurity": ["cybersecurity", "cyber security", "information security"],
    "TCP/IP": ["tcp/ip"],
    "Figma": ["figma"],
    "SAP": ["sap"],
    "Salesforce": ["salesforce"],
    "Agile": ["agile"],
    "Scrum": ["scrum"],
    "OOP": ["oop", "object-oriented", "object oriented"],
}

# ---------------------------------------------------------------------------
# Skills matched with EXACT case. Write the aliases exactly as they appear.
# ---------------------------------------------------------------------------
SKILLS_EXACT_CASE = {
    "Excel": ["Excel", "EXCEL"],
    "React": ["React", "ReactJS", "React.js"],
    "R": ["R", "RStudio"],
    "C": ["C"],
    "Swift": ["Swift"],
    "Rust": ["Rust"],
    "Apache Spark": ["Spark"],
    "Flask": ["Flask"],
}


def make_pattern(alias, ignore_case):
    """Build a regex that finds the alias as a whole word.

    "java" must not match inside "javascript", and "sql" must not match
    inside "mysql". So the characters just before and just after the
    alias must not be letters or digits.
    """
    if len(alias) == 1:
        # Single letters (C, R) need stricter rules, so that "R&D",
        # "C-level" and "Objective-C" do not count.
        before = r"(?<![A-Za-z0-9_+#./\-])"
        after = r"(?![A-Za-z0-9_+#&\-'])"
    else:
        before = r"(?<![A-Za-z0-9_+#.])"
        after = r"(?![A-Za-z0-9_+#])"

    text = before + re.escape(alias) + after
    if ignore_case:
        return re.compile(text, re.IGNORECASE)
    return re.compile(text)


# Build all the patterns once, when the file is imported.
# Each item is: [skill name, list of compiled patterns]
PATTERNS = []
for name in SKILLS:
    patterns = []
    for alias in SKILLS[name]:
        patterns.append(make_pattern(alias, True))
    PATTERNS.append([name, patterns])

for name in SKILLS_EXACT_CASE:
    patterns = []
    for alias in SKILLS_EXACT_CASE[name]:
        patterns.append(make_pattern(alias, False))
    PATTERNS.append([name, patterns])


def find_skills(text):
    """Return the list of skills found in one posting.

    Each skill appears at most once in the list, so a skill is
    counted once per posting.
    """
    found = []
    for item in PATTERNS:
        name = item[0]
        patterns = item[1]
        for pattern in patterns:
            if pattern.search(text):
                found.append(name)
                break  # skill found, no need to check its other aliases
    return found


# Quick self-test: python skills.py
if __name__ == "__main__":
    sample = ("We need a Data Analyst with SQL, Python and Excel. "
              "Experience with Power BI or Tableau, MySQL, and R is a plus. "
              "You will excel at teamwork. Our R&D team uses C-level reports.")
    print(find_skills(sample))
