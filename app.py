import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

load_dotenv()

app = Flask(__name__)

# AWS Configuration
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
MENU_TABLE_NAME = os.getenv("DYNAMODB_MENU_TABLE", "FoodDelivery_MenuItems")
ORDERS_TABLE_NAME = os.getenv("DYNAMODB_ORDERS_TABLE", "FoodDelivery_Orders")
USERS_TABLE_NAME = os.getenv("DYNAMODB_USERS_TABLE", "FoodDelivery_Users")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")

# Initialize Boto3 clients/resources
# On EC2 with an IAM Role attached, Boto3 automatically uses instance metadata credentials.
# Locally, it uses AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY or ~/.aws/credentials.
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sns_client = boto3.client("sns", region_name=AWS_REGION)

menu_table = dynamodb.Table(MENU_TABLE_NAME)
orders_table = dynamodb.Table(ORDERS_TABLE_NAME)
users_table = dynamodb.Table(USERS_TABLE_NAME)


def decimal_to_float(obj):
    """Recursively convert DynamoDB Decimal values to float/int for JSON serialization."""
    if isinstance(obj, list):
        return [decimal_to_float(i) for i in obj]
    if isinstance(obj, dict):
        return {k: decimal_to_float(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def publish_sns_notification(subject, message):
    """Publish an order notification to Amazon SNS if SNS_TOPIC_ARN is configured."""
    if not SNS_TOPIC_ARN:
        app.logger.info("SNS_TOPIC_ARN not set. Skipping SNS publish: %s", message)
        return {"status": "skipped", "reason": "SNS_TOPIC_ARN not configured"}
    try:
        response = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
        )
        return {"status": "sent", "message_id": response.get("MessageId")}
    except ClientError as exc:
        app.logger.error("Failed to publish SNS message: %s", exc)
        return {"status": "error", "reason": str(exc)}


# -------------------- Page Routes --------------------

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/orders")
def orders_page():
    return render_template("orders.html")


@app.route("/admin")
def admin_page():
    return render_template("admin.html")


# -------------------- API Routes --------------------

@app.route("/api/health", methods=["GET"])
def health_check():
    return jsonify({
        "status": "healthy",
        "region": AWS_REGION,
        "tables": {
            "menu": MENU_TABLE_NAME,
            "orders": ORDERS_TABLE_NAME,
            "users": USERS_TABLE_NAME,
        },
        "sns_configured": bool(SNS_TOPIC_ARN),
    })


@app.route("/api/menu", methods=["GET"])
def get_menu():
    """Fetch all menu items from DynamoDB."""
    try:
        response = menu_table.scan()
        items = decimal_to_float(response.get("Items", []))
        return jsonify({"items": items})
    except ClientError as exc:
        return jsonify({"error": exc.response["Error"]["Message"]}), 500


@app.route("/api/menu", methods=["POST"])
def add_menu_item():
    """Add a new menu item to DynamoDB."""
    data = request.get_json(force=True)
    required = ["name", "restaurant", "price", "category"]
    if not all(k in data and str(data[k]).strip() for k in required):
        return jsonify({"error": "Missing required fields: name, restaurant, price, category"}), 400

    item_id = f"ITEM-{uuid.uuid4().hex[:8].upper()}"
    item = {
        "item_id": item_id,
        "name": data["name"].strip(),
        "restaurant": data["restaurant"].strip(),
        "category": data["category"].strip(),
        "price": Decimal(str(data["price"])),
        "description": data.get("description", "").strip(),
        "image_url": data.get("image_url", "https://images.unsplash.com/photo-1546069901-ba9599a7e63c?w=600").strip(),
        "available": True,
    }
    try:
        menu_table.put_item(Item=item)
        return jsonify({"message": "Menu item added", "item": decimal_to_float(item)}), 201
    except ClientError as exc:
        return jsonify({"error": exc.response["Error"]["Message"]}), 500


@app.route("/api/orders", methods=["GET"])
def get_orders():
    """Fetch all orders from DynamoDB, sorted newest first."""
    try:
        response = orders_table.scan()
        items = decimal_to_float(response.get("Items", []))
        items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return jsonify({"orders": items})
    except ClientError as exc:
        return jsonify({"error": exc.response["Error"]["Message"]}), 500


@app.route("/api/orders", methods=["POST"])
def place_order():
    """Create a new order in DynamoDB and send an SNS notification."""
    data = request.get_json(force=True)
    customer_name = data.get("customer_name", "").strip()
    customer_email = data.get("customer_email", "").strip()
    delivery_address = data.get("delivery_address", "").strip()
    items = data.get("items", [])

    if not customer_name or not customer_email or not delivery_address or not items:
        return jsonify({"error": "Customer details and at least one item are required."}), 400

    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    user_id = f"USR-{uuid.uuid5(uuid.NAMESPACE_DNS, customer_email.lower()).hex[:8].upper()}"
    total_amount = sum(Decimal(str(i["price"])) * int(i["quantity"]) for i in items)
    created_at = datetime.now(timezone.utc).isoformat()

    order_record = {
        "order_id": order_id,
        "user_id": user_id,
        "customer_name": customer_name,
        "customer_email": customer_email,
        "delivery_address": delivery_address,
        "items": [
            {
                "item_id": i["item_id"],
                "name": i["name"],
                "quantity": int(i["quantity"]),
                "price": Decimal(str(i["price"])),
            }
            for i in items
        ],
        "total_amount": total_amount,
        "status": "Confirmed",
        "created_at": created_at,
    }

    user_record = {
        "user_id": user_id,
        "name": customer_name,
        "email": customer_email,
        "last_address": delivery_address,
        "updated_at": created_at,
    }

    try:
        users_table.put_item(Item=user_record)
        orders_table.put_item(Item=order_record)
    except ClientError as exc:
        return jsonify({"error": exc.response["Error"]["Message"]}), 500

    sns_result = publish_sns_notification(
        subject=f"New Food Order {order_id}",
        message=(
            f"Order {order_id} has been placed by {customer_name} ({customer_email}).\n"
            f"Delivery Address: {delivery_address}\n"
            f"Total Amount: ${total_amount:.2f}\n"
            f"Status: Confirmed"
        ),
    )

    return jsonify({
        "message": "Order placed successfully!",
        "order": decimal_to_float(order_record),
        "sns": sns_result,
    }), 201


@app.route("/api/orders/<order_id>/status", methods=["PUT"])
def update_order_status(order_id):
    """Update order status in DynamoDB and notify via Amazon SNS."""
    data = request.get_json(force=True)
    new_status = data.get("status", "").strip()
    valid_statuses = ["Confirmed", "Preparing", "Out for Delivery", "Delivered", "Cancelled"]
    if new_status not in valid_statuses:
        return jsonify({"error": f"Invalid status. Choose from: {', '.join(valid_statuses)}"}), 400

    try:
        response = orders_table.update_item(
            Key={"order_id": order_id},
            UpdateExpression="SET #s = :status",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":status": new_status},
            ReturnValues="ALL_NEW",
        )
        updated_order = decimal_to_float(response.get("Attributes", {}))
    except ClientError as exc:
        return jsonify({"error": exc.response["Error"]["Message"]}), 500

    sns_result = publish_sns_notification(
        subject=f"Order {order_id} Status Update: {new_status}",
        message=f"Your order {order_id} is now '{new_status}'.",
    )

    return jsonify({
        "message": f"Order {order_id} updated to {new_status}",
        "order": updated_order,
        "sns": sns_result,
    })


if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
