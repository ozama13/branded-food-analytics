import json
import boto3
import urllib.request
import datetime

s3 = boto3.client('s3', region_name='us-east-1')
BUCKET = 'retail-product-analytics-YOUR_ACCOUNT_ID'
API_KEY = 'YOUR_API_KEY'

CATEGORIES = [
    'Snacks',
    'Beverages',
    'Dairy',
    'Cereals',
    'Baby Foods'
]

def fetch_products(category, page=1):
    url = (
        f"https://api.nal.usda.gov/fdc/v1/foods/search"
        f"?query={urllib.parse.quote(category)}"
        f"&dataType=Branded"
        f"&pageSize=100"
        f"&pageNumber={page}"
        f"&api_key={API_KEY}"
    )
    req = urllib.request.Request(url, headers={'User-Agent': 'retail-analytics-pipeline/1.0'})
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.loads(response.read())

def lambda_handler(event, context):
    # Add this import at the top level
    import urllib.parse
    
    timestamp = datetime.datetime.utcnow().strftime('%Y-%m-%d')
    total = 0

    for category in CATEGORIES:
        print(f"Fetching category: {category}")
        
        data = fetch_products(category)
        products = data.get('foods', [])

        if not products:
            print(f"No products found for {category}")
            continue

        s3_key = (
            f"raw/{category.lower().replace(' ', '-')}/"
            f"date={timestamp}/"
            f"products.json"
        )

        s3.put_object(
            Bucket=BUCKET,
            Key=s3_key,
            Body=json.dumps(products).encode('utf-8'),
            ContentType='application/json'
        )

        print(f"Saved {len(products)} products for {category}")
        total += len(products)

    print(f"Total products ingested: {total}")
    return {"statusCode": 200, "body": f"Ingested {total} products"}