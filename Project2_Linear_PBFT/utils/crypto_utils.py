import base64
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives import hashes

def serialize_private_key(private_key):
    return private_key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                     serialization.NoEncryption()).decode()

def serialize_public_key(public_key):
    return public_key.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()

def deserialize_private_key(serialized_private_key):
    return serialization.load_pem_private_key(serialized_private_key.encode(), None)

def deserialize_public_key(serialized_public_key):
    return serialization.load_pem_public_key(serialized_public_key.encode())

def sign(private_key, serialized_message):
    signature = private_key.sign(
        serialized_message,
        hashes.SHA256()
    )
    return signature

def verify(public_key, serialized_message, signature):
    try:
        public_key.verify(
            signature,
            serialized_message,
            hashes.SHA256()
        )
        return 1
    except Exception:
        return 0

def calculate_digest(serialized_message):
    digest = hashes.Hash(hashes.SHA256())
    digest.update(serialized_message)
    return digest.finalize()
