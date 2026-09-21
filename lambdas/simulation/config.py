"""
Configuration for the simulation Lambda.

Database credentials are read from environment variables.
Seed catalogs for customers and agents are defined here as static data.
"""

import os


# ---------------------------------------------------------------------------
# MySQL connection settings (Aiven cluster)
# ---------------------------------------------------------------------------
DB_CONFIG = {
    "host": os.environ.get("MYSQL_HOST", "localhost"),
    "port": int(os.environ.get("MYSQL_PORT", 18091)),
    "user": os.environ.get("MYSQL_USER", "root"),
    "password": os.environ.get("MYSQL_PASSWORD", ""),
    "database": os.environ.get("MYSQL_DATABASE", "incident_intelligence"),
}

# Aiven MySQL requires SSL — path to the CA cert file
MYSQL_SSL_CA = os.environ.get("MYSQL_SSL_CA", "")

# ---------------------------------------------------------------------------
# Ticket generation tunables
# ---------------------------------------------------------------------------
# How many tickets to generate per Lambda invocation
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 100))

# ---------------------------------------------------------------------------
# Seed catalog: 30 customers
# ---------------------------------------------------------------------------
CUSTOMERS = [
    ("CUST-0001", "Alexander Wright",       "alexander.wright@apextech.com",        "United States"),
    ("CUST-0002", "Elena Rostova",           "elena.rostova@nordicdata.fi",          "Finland"),
    ("CUST-0003", "Kenji Sato",              "kenji.sato@nippon-logistics.co.jp",    "Japan"),
    ("CUST-0004", "Amara Okafor",            "amara.okafor@lagosfintech.ng",         "Nigeria"),
    ("CUST-0005", "Carlos Mendoza",          "carlos.mendoza@latamretail.com.br",    "Brazil"),
    ("CUST-0006", "Sophie Dubois",           "sophie.dubois@luxeparis.fr",           "France"),
    ("CUST-0007", "Liam O'Connor",           "liam.oconnor@dublincloud.ie",          "Ireland"),
    ("CUST-0008", "Fatima Al-Mansoor",       "fatima.almansoor@gulfenergy.ae",       "United Arab Emirates"),
    ("CUST-0009", "Chen Wei",                "chen.wei@shanghaisoft.cn",             "China"),
    ("CUST-0010", "Priya Sharma",            "priya.sharma@bangalorefin.in",         "India"),
    ("CUST-0011", "Lukas Schneider",         "lukas.schneider@berlinauto.de",        "Germany"),
    ("CUST-0012", "Isabella Rossi",          "isabella.rossi@milano-design.it",      "Italy"),
    ("CUST-0013", "Mateo Fernandez",         "mateo.fernandez@buenosaires.ar",       "Argentina"),
    ("CUST-0014", "Chloe Tremblay",          "chloe.tremblay@montrealbiotech.ca",   "Canada"),
    ("CUST-0015", "Oliver Hansen",           "oliver.hansen@copenhagenship.dk",      "Denmark"),
    ("CUST-0016", "Zainab Kimani",           "zainab.kimani@nairobiglobal.ke",       "Kenya"),
    ("CUST-0017", "Jack Morrison",           "jack.morrison@sydneytech.com.au",      "Australia"),
    ("CUST-0018", "Min-Jun Park",            "minjun.park@seoulinnovate.kr",         "South Korea"),
    ("CUST-0019", "Nathalie Van Der Berg",   "nathalie.berg@amsterdamfin.nl",        "Netherlands"),
    ("CUST-0020", "Alejandro Morales",       "alejandro.morales@mexicocargo.mx",     "Mexico"),
    ("CUST-0021", "Kavita Thapa",            "kavita.thapa@himalayantrading.np",     "Nepal"),
    ("CUST-0022", "Jan Kowalski",            "jan.kowalski@warsawdynamics.pl",       "Poland"),
    ("CUST-0023", "Lucia Santos",            "lucia.santos@lisbontech.pt",           "Portugal"),
    ("CUST-0024", "Tariq Mahmoud",           "tariq.mahmoud@cairodelta.eg",          "Egypt"),
    ("CUST-0025", "Emma Watson",             "emma.watson@londonfintech.co.uk",      "United Kingdom"),
    ("CUST-0026", "Siti Nurhaliza",          "siti.nurhaliza@singaporesaas.sg",      "Singapore"),
    ("CUST-0027", "Johan Lindgren",          "johan.lindgren@stockholmtelecom.se",   "Sweden"),
    ("CUST-0028", "Beatriz Silva",           "beatriz.silva@santiagoenergies.cl",    "Chile"),
    ("CUST-0029", "Thabo Mbeki",             "thabo.mbeki@joburgmining.co.za",       "South Africa"),
    ("CUST-0030", "Nguyen Van Minh",         "nguyen.minh@saigontech.vn",            "Vietnam"),
]

# ---------------------------------------------------------------------------
# Seed catalog: 10 agents
# ---------------------------------------------------------------------------
AGENTS = [
    ("AGT-0001", "Sarah Jenkins"),
    ("AGT-0002", "Marcus Vance"),
    ("AGT-0003", "Aaliyah Patel"),
    ("AGT-0004", "David Kim"),
    ("AGT-0005", "Rachel Green"),
    ("AGT-0006", "Yuki Tanaka"),
    ("AGT-0007", "Carlos Mendez"),
    ("AGT-0008", "Zainab Mansoor"),
    ("AGT-0009", "Oliver Hansen"),
    ("AGT-0010", "Elena Rodriguez"),
]

# ---------------------------------------------------------------------------
# Ticket field options
# ---------------------------------------------------------------------------
ISSUE_CATEGORIES = [
    "Billing",
    "Technical",
    "Account",
    "Feature Request",
    "General Inquiry",
]

PRIORITY_LEVELS = ["Low", "Medium", "High", "Critical"]

TICKET_CHANNELS = [
    "Web Portal",
    "Email",
    "Live Chat",
    "Phone",
    "Mobile App",
    "API",
]

TICKET_STATUSES_UNRESOLVED = ["Open", "In Progress", "Pending Customer"]
TICKET_STATUSES_RESOLVED   = ["Resolved", "Closed"]

# ---------------------------------------------------------------------------
# Realistic subject / description templates per issue category
# ---------------------------------------------------------------------------
TICKET_TEMPLATES = {
    "Billing": [
        ("Invoice dispute on monthly subscription",
         "I was double-charged on my latest renewal cycle. Please review and issue a refund."),
        ("Payment method update failing",
         "I have been trying to update my payment method but the form keeps returning an error."),
        ("Refund status inquiry",
         "I requested a refund two weeks ago and have not received any update."),
        ("Unexpected charge on account",
         "I noticed an unexpected charge on my statement that I did not authorize."),
        ("Subscription cancellation not processed",
         "My subscription renewed automatically even though I submitted a cancellation request."),
    ],
    "Technical": [
        ("Application crashes on settings page",
         "The application crashes every time I open the settings tab on both Chrome and Firefox."),
        ("Data not syncing across devices",
         "Changes made on the desktop app are not reflected on mobile even after force-syncing."),
        ("High latency on API endpoint",
         "REST API response time is exceeding 4500ms on the /v2/events endpoint during peak hours."),
        ("Dashboard not loading data",
         "The analytics dashboard shows a spinning wheel and never loads any data."),
        ("File upload timing out",
         "Large file uploads consistently time out before completion."),
    ],
    "Account": [
        ("Cannot log in after password reset",
         "I reset my password but still cannot log in. The system says credentials are invalid."),
        ("Two-factor authentication issues",
         "I lost my authenticator device and can no longer complete 2FA login. Need a reset."),
        ("Account locked after multiple attempts",
         "My account has been locked after several failed login attempts. Please unlock it."),
        ("Profile information update request",
         "I need to update the email address associated with my account."),
        ("Permission denied accessing admin panel",
         "I have admin access but I am getting a 403 Forbidden error on the admin dashboard."),
    ],
    "Feature Request": [
        ("SSO integration with Okta",
         "We would like SAML-based SSO integration with Okta for our enterprise team."),
        ("Dark mode for web application",
         "Please consider adding a dark mode option to the web application for accessibility."),
        ("Bulk export to CSV",
         "We need the ability to bulk-export report data to CSV format for offline analysis."),
        ("Mobile push notifications",
         "Push notifications on the mobile app for critical alerts would greatly help our workflow."),
        ("API rate limit increase",
         "Our current API rate limit is insufficient for our integration volume. Requesting an increase."),
    ],
    "General Inquiry": [
        ("Office location and hours of operation",
         "Could you provide the address and operating hours for your headquarters?"),
        ("Enterprise plan pricing inquiry",
         "I would like to learn more about Enterprise plan pricing and feature comparison."),
        ("Partnership opportunity discussion",
         "We are interested in exploring a technology partnership. Who should we contact?"),
        ("Product roadmap availability",
         "Is there a public product roadmap we can review to plan our integration timeline?"),
        ("Compliance certification status",
         "Does your platform hold SOC 2 Type II and ISO 27001 certifications?"),
    ],
}
