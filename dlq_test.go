package om

import "testing"

func TestDeadLetterPolicyRequiresTopicAndSubscription(t *testing.T) {
	c := &Client{}
	_, err := c.SubscribeWithDeadLetter(nil, "t", "s", "Exclusive", &DeadLetterPolicy{})
	if err == nil {
		t.Fatal("expected error when dlq topic/subscription missing")
	}
}

func TestDeadLetterMaxDefault(t *testing.T) {
	var p *DeadLetterPolicy
	if p.maxRedeliver() != 16 {
		t.Fatalf("nil policy max=%d", p.maxRedeliver())
	}
	p = &DeadLetterPolicy{Topic: "a", Subscription: "b"}
	if p.maxRedeliver() != 16 {
		t.Fatalf("zero max should default to 16, got %d", p.maxRedeliver())
	}
	p.MaxRedeliverCount = 3
	if p.maxRedeliver() != 3 {
		t.Fatalf("got %d", p.maxRedeliver())
	}
}
