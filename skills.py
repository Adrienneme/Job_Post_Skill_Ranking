"""skills.py: skill list and find_skills(). Not an MPI program; analyzer.py imports it."""

import re

# ---------------------------------------------------------------------------
# Skills matched without caring about case. Write the aliases in lowercase.
# ---------------------------------------------------------------------------
SKILLS = {
    # Programming languages
    "Python": ["python"],
    "Java": ["java"],
    "JavaScript": ["javascript", "ecmascript"],   # "JS" is in SKILLS_EXACT_CASE
    "TypeScript": ["typescript"],
    "C++": ["c++", "cpp"],
    "C#": ["c#", "c sharp"],
    "Go": ["golang"],      # plain "Go" is a short name, see SHORT_NAMES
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
    "JavaScript": ["JS"],
    "Excel": ["Excel", "EXCEL"],
    "React": ["React", "ReactJS", "React.js"],
    "R": ["RStudio"],
    "Swift": ["Swift"],
    "Rust": ["Rust"],
    "Apache Spark": ["Spark"],
    "Flask": ["Flask"],
}

# ---------------------------------------------------------------------------
# Short names that are also normal words or letters: Go, R, C.
# They are counted only when ALL of these are true:
#   1. the case matches exactly ("Go", not "go" or "GO")
#   2. they are not part of C++, C#, R&D, C-level
#   3. they sit in a list next to another skill ("Python, Go, Rust"),
#      OR a word like "language" or "programming" is close by
# ---------------------------------------------------------------------------
SHORT_NAMES = {"Go": "Go", "R": "R", "C": "C"}
CONTEXT_WORDS = ["language", "programming", "developer", "golang"]
GAP = re.compile(r"[\s,/&|]*(?:(?:and|or)[\s,/&|]+)?")   # what may sit between two skills in a list


def make_pattern(alias, ignore_case, short=False):
    """Build a regex that finds the alias as a whole word.

    \b does not work next to symbols (C++, .NET, Node.js), so we say
    "no letter or digit just before or after" instead. "java" does not
    match inside "javascript", and "sql" does not match inside "mysql".
    """
    before = r"(?<![A-Za-z0-9])"
    after = r"(?![A-Za-z0-9])"
    if short:
        after = r"(?![A-Za-z0-9+#&\-])"      # not C++, C#, R&D, C-level
    text = before + re.escape(alias) + after
    if ignore_case:
        return re.compile(text, re.IGNORECASE)
    return re.compile(text)


# Build all the patterns once, when the file is imported.
# PATTERNS: [skill name, list of compiled patterns]
table = {}
for name, aliases in SKILLS.items():
    table[name] = [make_pattern(alias, True) for alias in aliases]
for name, aliases in SKILLS_EXACT_CASE.items():
    table.setdefault(name, [])
    table[name] += [make_pattern(alias, False) for alias in aliases]
PATTERNS = list(table.items())
SHORT_PATTERNS = [[name, make_pattern(alias, False, True)] for name, alias in SHORT_NAMES.items()]


PESO_AMOUNT = re.compile(r"\s?\d")                       # "PHP 30,000", "PHP30k"
PESO_BEFORE = re.compile(r"(?:salary|rate|pay)[\s:]*$", re.IGNORECASE)   # "salary: PHP"


def is_peso(text, match):
    """True if this PHP match is the Philippine peso, not the language."""
    word = match.group()
    if word != word.upper() and word != word.lower():       # "Php" in mixed case
        return True
    if PESO_AMOUNT.match(text, match.end()):
        return True
    return PESO_BEFORE.search(text[max(0, match.start() - 12):match.start()]) is not None


def in_list(text, start, end, spans):
    """True if another skill sits right before or right after text[start:end], like "Python, Go"."""
    for other_start, other_end in spans:
        if other_end <= start and GAP.fullmatch(text[other_end:start]):
            return True
        if other_start >= end and GAP.fullmatch(text[end:other_start]):
            return True
    return False


def find_skills(text):
    """Return the list of skills found in one posting.

    Each skill appears at most once in the list, so a skill is
    counted once per posting.
    """
    found = []
    spans = []      # where the normal skills were found, used for the list rule
    for name, patterns in PATTERNS:
        hit = False
        for pattern in patterns:
            for match in pattern.finditer(text):
                if name == "PHP" and is_peso(text, match):
                    continue
                spans.append(match.span())
                hit = True
        if hit:
            found.append(name)

    for name, pattern in SHORT_PATTERNS:
        if name in found:
            continue
        for match in pattern.finditer(text):
            start, end = match.span()
            near = text[max(0, start - 20):end + 20].lower()
            has_word = any(word in near for word in CONTEXT_WORDS)
            if has_word or in_list(text, start, end, spans):
                found.append(name)
                break
    return found


# ---------------------------------------------------------------------------
# Small test: python skills.py
# ---------------------------------------------------------------------------
TESTS = [
    ("We use Python, Go, Rust and SQL.", ["Python", "Go", "Rust", "SQL"]),
    ("Go to market with the R&D team, C-level support.", []),
    ("Experience with C++ or C# required.", ["C++", "C#"]),
    ("Strong JavaScript and Node.js, plus JS tooling. Java is a plus.", ["JavaScript", "Node.js", "Java"]),
    ("R programming and Excel; MySQL, PostgreSQL.", ["R", "Excel", "MySQL", "PostgreSQL"]),
    ("Salary PHP 30,000 to PHP30k, or PHP 25k-35k, paid in Php.", []),
    ("PHP, Laravel, MySQL. PHP developer, 3 years of PHP programming. Rate: PHP 500.", ["PHP", "Laravel", "MySQL"]),
    ("Backend in Golang. We go fast. Knowledge of C/C++.", ["Go", "C++", "C"]),
]

if __name__ == "__main__":
    for sentence, expected in TESTS:
        got = find_skills(sentence)
        assert sorted(got) == sorted(expected), f"{sentence!r}: got {got}, expected {expected}"
    print("skills.py: all tests passed", flush=True)
