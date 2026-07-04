"""Generates sample_batch.json with 1,000 sample PromptItem-shaped records.

Run with: python scripts/generate_sample_batch.py
"""

from __future__ import annotations

import json
import random
from pathlib import Path

DEFAULT_MODEL = "meta-llama-3-8b-instruct"

TOPICS = [
    "climate change",
    "the French Revolution",
    "quantum computing",
    "the history of jazz",
    "machine learning",
    "the water cycle",
    "the Roman Empire",
    "renewable energy",
    "the human immune system",
    "ancient Egyptian mythology",
    "the stock market",
    "photosynthesis",
    "the Cold War",
    "black holes",
    "the Renaissance",
    "cryptocurrency",
    "the Great Barrier Reef",
    "the theory of relativity",
    "the Silk Road",
    "artificial general intelligence",
    "the Industrial Revolution",
    "coral reef ecosystems",
    "the printing press",
    "space exploration",
    "the American Civil War",
]

PRODUCTS = [
    "a wireless keyboard",
    "a stainless steel water bottle",
    "a pair of running shoes",
    "a smart thermostat",
    "a leather backpack",
    "a noise-cancelling headset",
    "a standing desk",
    "a portable espresso maker",
    "a fitness tracker",
    "a solar-powered phone charger",
]

CREATIVE_PROMPTS = [
    "Write a short story about a lighthouse keeper who discovers a message in a bottle.",
    "Compose a haiku about the first snowfall of winter.",
    "Write a two-sentence horror story set in an abandoned subway station.",
    "Describe a bustling marketplace on a distant alien planet.",
    "Write a limerick about a cat who refuses to come inside.",
    "Invent a myth explaining why the moon changes shape.",
    "Write a letter from a time traveler to their past self.",
    "Describe the sound of rain from the perspective of a leaf.",
    "Write a short dialogue between the sun and the moon.",
    "Compose a poem about a city that never sleeps.",
]

CLASSIFICATION_TEXTS = [
    "I absolutely loved this movie, the acting was superb!",
    "The service at this restaurant was slow and the food was cold.",
    "This laptop exceeded my expectations in every way.",
    "I'm not sure how I feel about the new update.",
    "The concert was the best experience of my life.",
    "Delivery took three weeks longer than promised.",
    "The instructions were confusing and hard to follow.",
    "Customer support resolved my issue within minutes.",
    "The battery life on this phone is disappointing.",
    "This book kept me hooked from start to finish.",
]

QA_QUESTIONS = [
    "What is the capital of Australia?",
    "Who wrote the novel '1984'?",
    "What is the boiling point of water at sea level in Celsius?",
    "How many continents are there on Earth?",
    "What year did the Berlin Wall fall?",
    "What is the chemical symbol for gold?",
    "Who painted the Mona Lisa?",
    "What is the largest planet in our solar system?",
    "How many bones are in the adult human body?",
    "What language has the most native speakers worldwide?",
]

LANGUAGES = ["French", "Spanish", "German", "Japanese", "Mandarin", "Portuguese", "Italian", "Korean"]

CODE_TASKS = [
    "Write a Python function to check if a string is a palindrome.",
    "Write a SQL query to find the top 5 highest-paid employees.",
    "Explain the difference between a list and a tuple in Python.",
    "Write a function to reverse a linked list.",
    "Explain what a race condition is in concurrent programming.",
    "Write a regular expression to validate an email address.",
    "Explain the difference between REST and GraphQL APIs.",
    "Write a function to find the nth Fibonacci number using memoization.",
]


def build_prompt_generators():
    def summarization():
        topic = random.choice(TOPICS)
        return f"Summarize the key points of {topic} in three concise sentences."

    def qa():
        return random.choice(QA_QUESTIONS)

    def classification():
        text = random.choice(CLASSIFICATION_TEXTS)
        return f"Classify the sentiment of the following review as positive, negative, or neutral: \"{text}\""

    def creative_writing():
        return random.choice(CREATIVE_PROMPTS)

    def translation():
        lang = random.choice(LANGUAGES)
        topic = random.choice(TOPICS)
        return f"Translate the following sentence into {lang}: \"I am learning about {topic} today.\""

    def code():
        return random.choice(CODE_TASKS)

    def product_description():
        product = random.choice(PRODUCTS)
        return f"Write a compelling one-paragraph product description for {product}."

    def explanation():
        topic = random.choice(TOPICS)
        return f"Explain {topic} to a curious 10-year-old in simple terms."

    return [
        summarization,
        qa,
        classification,
        creative_writing,
        translation,
        code,
        product_description,
        explanation,
    ]


def generate_parameters() -> dict:
    """Simple parameters with slight variation, similar in spirit to design.md."""
    temperature = round(random.choice([0.3, 0.5, 0.7, 0.8, 0.9]), 2)
    max_tokens = random.choice([128, 192, 256, 320, 512])
    return {"temperature": temperature, "max_tokens": max_tokens}


def main() -> None:
    random.seed(42)
    generators = build_prompt_generators()
    items = []
    for _ in range(1000):
        generator = random.choice(generators)
        prompt = generator()
        items.append(
            {
                "prompt": prompt,
                "model": DEFAULT_MODEL,
                "parameters": generate_parameters(),
            }
        )

    output_path = Path(__file__).resolve().parent.parent / "sample_batch.json"
    with output_path.open("w", encoding="utf-8") as f:
        json.dump(items, f, indent=2)

    print(f"Wrote {len(items)} items to {output_path}")


if __name__ == "__main__":
    main()
