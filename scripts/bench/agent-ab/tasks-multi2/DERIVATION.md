# tasks-multi2: derivation of the expected answers (file:line per item)

Paths are relative to the workspace made by `tasks.py prepare` (`<system>/<repository>/<path inside the split repository>`);
the line numbers are those of the upstream files at the pinned commits (a split repository is the upstream directory
unchanged). Method: the regex truth sites (`scripts/bench/eda/truth/modular-monolith-with-ddd.json`,
`.../digital-restaurant.json`) were read one by one with the code around each line (the event class at the site, the
handler class, the repository) for MM2, DR1 and DR2. MM1 is not in the regex truth (its 11 `publish` sites are `_mediator.Publish`
in the inbox, outbox and dispatcher; `_eventsBus.Publish(new X(..))` and `SubscribeToIntegrationEvent<X>` are not truth sites) and was
derived from my own `grep` of those two calls and of `INotificationHandler<...IntegrationEvent>`. Everything was then re-derived by `second_pass.py` (README.md, "Second pass"). mesh-mcp was not used.

The prompts describe these rules by behaviour (README, "Tasks"); the mechanism words below are the truth's vocabulary, not the prompts'.

Rules that decide the edge cases: a "handler" is a class implementing `INotificationHandler<T>` (MM; plus, in MM2 only, a read-model projector, see the rule after this one) or a method annotated
`@EventHandler` or `@SagaEventHandler` whose first parameter is the event class (DR; `@EventSourcingHandler` is excluded:
it replays an aggregate's own events); test projects and `BuildingBlocks` handlers (the generic `T` decorator) are
excluded; a variable passed to `AddDomainEvent` is resolved to the `new X(...)` that initialised it (all 18 Payments
sites, `Subscription.cs:50` ... `PriceListItem.cs:78`); `MeetingFeePayment.Expire()` (`mmddd/Payments/Domain/MeetingFeePayments/MeetingFeePayment.cs:30-39`) raises a `MeetingFeePaymentPaidDomainEvent` carrying the status Expired, so there is no `MeetingFeePaymentExpiredDomainEvent` line (`SubscriptionPayment.Expire()` does raise its own `SubscriptionPaymentExpiredDomainEvent`, `SubscriptionPayment.cs:66-75`).

MM2 projector rule (added after review of PR #203; aligns MM2 with DR, where a read-model updater is a reaction and an aggregate rebuilding its own state is not): a class named `*Projector` (read-model updater, `Payments/Application/**`) reacts to the domain event class `X` of each of its `When(X)` methods, one `X handle Payments` line per distinct `X`. The projectors are registered by `Name.EndsWith("Projector")` (`mmddd/Payments/Infrastructure/Configuration/DataAccess/DataAccessModule.cs:45-47`), fed every domain event by `SubscriptionsManager` (`mmddd/Payments/Infrastructure/AggregateStore/SubscriptionsManager.cs:49-53`) and started by `RunEventsProjectors()` (`mmddd/Payments/Infrastructure/Configuration/PaymentsStartup.cs:101`); each dispatches `When((dynamic)@event)` to the overload for the event type. Excluded: the `When(X)` methods of the aggregates themselves (`Payments/Domain/**`, e.g. `Subscription.cs:81-99`, `MeetingFee.cs:64-83`): they rebuild the emitting object's own state, which the MM2 prompt rules out in words. `second_pass.py` applies the same rule with its own regex (any non-test class named `*Projector`, its `Task When(XDomainEvent` overloads). No other module has a projector.

## MM1 (8 lines): `PublisherModule EventClassName ConsumerModule`

| expected line | publish site | subscription | handler |
|---|---|---|---|
| `Registrations NewUserRegisteredIntegrationEvent Administration` | mmddd/Registrations/Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs:18 | mmddd/Administration/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:22 | mmddd/Administration/Application/Members/NewUserRegisteredIntegrationEventHandler.cs:8 |
| `Registrations NewUserRegisteredIntegrationEvent Meetings` | mmddd/Registrations/Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs:18 | mmddd/Meetings/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:24 | mmddd/Meetings/Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs:7 |
| `Registrations NewUserRegisteredIntegrationEvent Payments` | mmddd/Registrations/Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs:18 | mmddd/Payments/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:23 | mmddd/Payments/Application/Payers/CreatePayer/NewUserRegisteredIntegrationEventHandler.cs:7 |
| `Meetings MeetingGroupProposedIntegrationEvent Administration` | mmddd/Meetings/Application/MeetingGroupProposals/MeetingGroupProposedNotificationHandler.cs:18 | mmddd/Administration/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:21 | mmddd/Administration/Application/MeetingGroupProposals/MeetingGroupProposedIntegrationEventHandler.cs:8 |
| `Meetings MeetingAttendeeAddedIntegrationEvent Payments` | mmddd/Meetings/Application/Meetings/SendMeetingAttendeeAddedEmail/MeetingAttendeeAddedPublishEventNotificationHandler.cs:18 | mmddd/Payments/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:24 | mmddd/Payments/Application/MeetingFees/MeetingAttendeeAddedIntegrationEventHandler.cs:8 |
| `Administration MeetingGroupProposalAcceptedIntegrationEvent Meetings` | mmddd/Administration/Application/MeetingGroupProposals/AcceptMeetingGroupProposal/MeetingGroupProposalAcceptedNotificationHandler.cs:18 | mmddd/Meetings/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:22 | mmddd/Meetings/Application/MeetingGroupProposals/MeetingGroupProposalAcceptedIntegrationEventHandler.cs:9 |
| `Payments SubscriptionExpirationDateChangedIntegrationEvent Meetings` | mmddd/Payments/Application/Subscriptions/RenewSubscription/SubscriptionRenewedNotificationHandler.cs:18, mmddd/Payments/Application/Subscriptions/CreateSubscription/SubscriptionCreatedNotificationHandler.cs:18 | mmddd/Meetings/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:23 | mmddd/Meetings/Application/MemberSubscriptions/SubscriptionExpirationDateChangedIntegrationEventHandler.cs:9 |
| `Payments MeetingFeePaidIntegrationEvent Meetings` | mmddd/Payments/Application/MeetingFees/MarkMeetingFeeAsPaid/MeetingFeePaidNotificationHandler.cs:27 | mmddd/Meetings/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:25 | mmddd/Meetings/Application/Meetings/MeetingFeePaidIntegrationEventHandler.cs:7 |

Excluded by the stated rules (the traps): `Payments` subscribes to `MeetingGroupProposalAcceptedIntegrationEvent` (mmddd/Payments/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:22) but has no handler for it; `UserAccess` subscribes to `MemberCreatedIntegrationEvent` (mmddd/UserAccess/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:20), declared in `Meetings` and published by nobody; `Registrations` has the same subscription commented out (`mmddd/Registrations/Infrastructure/Configuration/EventsBus/EventsBusStartup.cs:19`); `BuildingBlocks` (`IEventsBus`, `InMemoryEventBus`) carries the messages and publishes none of its own.

## MM2 (99 lines): `EventClassName raise Module` / `EventClassName handle Module`

| expected line | evidence (file:line) |
|---|---|
| `MeetingAttendeeAddedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:80 |
| `MeetingAttendeeAddedIntegrationEvent handle Payments` | mmddd/Payments/Application/MeetingFees/MeetingAttendeeAddedIntegrationEventHandler.cs:8 |
| `MeetingAttendeeAddedNotification handle Meetings` | mmddd/Meetings/Application/Meetings/SendMeetingAttendeeAddedEmail/MeetingAttendeeAddedNotificationHandler.cs:6, mmddd/Meetings/Application/Meetings/SendMeetingAttendeeAddedEmail/MeetingAttendeeAddedPublishEventNotificationHandler.cs:7 |
| `MeetingAttendeeChangedDecisionDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:95 |
| `MeetingAttendeeFeePaidDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:149 |
| `MeetingAttendeeRemovedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:142 |
| `MeetingCanceledDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/Meeting.cs:288 |
| `MeetingCommentAddedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingComments/MeetingComment.cs:63 |
| `MeetingCommentEditedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingComments/MeetingComment.cs:87 |
| `MeetingCommentLikedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingMemberCommentLikes/MeetingMemberCommentLike.cs:27 |
| `MeetingCommentLikedNotification handle Meetings` | mmddd/Meetings/Application/MeetingComments/MeetingCommentLikedNotificationHandler.cs:7 |
| `MeetingCommentRemovedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingComments/MeetingComment.cs:98 |
| `MeetingCommentUnlikedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingMemberCommentLikes/MeetingMemberCommentLike.cs:32 |
| `MeetingCommentUnlikedNotification handle Meetings` | mmddd/Meetings/Application/MeetingComments/MeetingCommentUnlikeNotificationHandler.cs:7 |
| `MeetingCommentingConfigurationCreatedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingCommentingConfigurations/MeetingCommentingConfiguration.cs:24 |
| `MeetingCommentingDisabledDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingCommentingConfigurations/MeetingCommentingConfiguration.cs:50 |
| `MeetingCommentingEnabledDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingCommentingConfigurations/MeetingCommentingConfiguration.cs:39 |
| `MeetingCreatedDomainEvent handle Meetings` | mmddd/Meetings/Application/MeetingCommentingConfigurations/MeetingCreatedEventHandler.cs:8 |
| `MeetingCreatedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/Meeting.cs:113 |
| `MeetingFeeCanceledDomainEvent handle Payments` | mmddd/Payments/Application/MeetingFees/GetMeetingFees/MeetingFeesProjector.cs:51 |
| `MeetingFeeCreatedDomainEvent handle Payments` | mmddd/Payments/Application/MeetingFees/GetMeetingFees/MeetingFeesProjector.cs:24 |
| `MeetingFeeCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/MeetingFees/MeetingFee.cs:43 |
| `MeetingFeeExpiredDomainEvent handle Payments` | mmddd/Payments/Application/MeetingFees/GetMeetingFees/MeetingFeesProjector.cs:46 |
| `MeetingFeePaidDomainEvent handle Payments` | mmddd/Payments/Application/MeetingFees/GetMeetingFees/MeetingFeesProjector.cs:41 |
| `MeetingFeePaidDomainEvent raise Payments` | mmddd/Payments/Domain/MeetingFees/MeetingFee.cs:56 |
| `MeetingFeePaidIntegrationEvent handle Meetings` | mmddd/Meetings/Application/Meetings/MeetingFeePaidIntegrationEventHandler.cs:7 |
| `MeetingFeePaidNotification handle Payments` | mmddd/Payments/Application/MeetingFees/MarkMeetingFeeAsPaid/MeetingFeePaidNotificationHandler.cs:9 |
| `MeetingFeePaymentCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/MeetingFeePayments/MeetingFeePayment.cs:25 |
| `MeetingFeePaymentPaidDomainEvent raise Payments` | mmddd/Payments/Domain/MeetingFeePayments/MeetingFeePayment.cs:38, mmddd/Payments/Domain/MeetingFeePayments/MeetingFeePayment.cs:49 |
| `MeetingFeePaymentPaidNotification handle Payments` | mmddd/Payments/Application/MeetingFees/MarkMeetingFeePaymentAsPaid/MeetingFeePaymentPaidNotificationHandler.cs:9 |
| `MeetingGroupCreatedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroups/MeetingGroup.cs:53 |
| `MeetingGroupCreatedNotification handle Meetings` | mmddd/Meetings/Application/MeetingGroups/MeetingGroupCreatedSendEmailHandler.cs:7 |
| `MeetingGroupGeneralAttributesEditedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroups/MeetingGroup.cs:64 |
| `MeetingGroupMemberLeftGroupDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroups/MeetingGroupMember.cs:54 |
| `MeetingGroupPaymentInfoUpdatedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroups/MeetingGroup.cs:87 |
| `MeetingGroupProposalAcceptedDomainEvent raise Administration` | mmddd/Administration/Domain/MeetingGroupProposals/MeetingGroupProposal.cs:60 |
| `MeetingGroupProposalAcceptedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroupProposals/MeetingGroupProposal.cs:68 |
| `MeetingGroupProposalAcceptedIntegrationEvent handle Meetings` | mmddd/Meetings/Application/MeetingGroupProposals/MeetingGroupProposalAcceptedIntegrationEventHandler.cs:9 |
| `MeetingGroupProposalAcceptedNotification handle Administration` | mmddd/Administration/Application/MeetingGroupProposals/AcceptMeetingGroupProposal/MeetingGroupProposalAcceptedNotificationHandler.cs:7 |
| `MeetingGroupProposalAcceptedNotification handle Meetings` | mmddd/Meetings/Application/MeetingGroupProposals/AcceptMeetingGroupProposal/MeetingGroupProposalAcceptedNotificationHandler.cs:7 |
| `MeetingGroupProposalRejectedDomainEvent raise Administration` | mmddd/Administration/Domain/MeetingGroupProposals/MeetingGroupProposal.cs:72 |
| `MeetingGroupProposalVerificationRequestedDomainEvent raise Administration` | mmddd/Administration/Domain/MeetingGroupProposals/MeetingGroupProposal.cs:42 |
| `MeetingGroupProposedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroupProposals/MeetingGroupProposal.cs:50 |
| `MeetingGroupProposedIntegrationEvent handle Administration` | mmddd/Administration/Application/MeetingGroupProposals/MeetingGroupProposedIntegrationEventHandler.cs:8 |
| `MeetingGroupProposedNotification handle Meetings` | mmddd/Meetings/Application/MeetingGroupProposals/MeetingGroupProposedNotificationHandler.cs:7 |
| `MeetingMainAttributesChangedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/Meeting.cs:153 |
| `MeetingNotAttendeeAddedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingNotAttendee.cs:31 |
| `MeetingNotAttendeeChangedDecisionDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingNotAttendee.cs:49 |
| `MeetingWaitlistMemberAddedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingWaitlistMember.cs:35 |
| `MemberCreatedDomainEvent raise Administration` | mmddd/Administration/Domain/Members/Member.cs:37 |
| `MemberCreatedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Members/Member.cs:43 |
| `MemberCreatedNotification handle Meetings` | mmddd/Meetings/Application/Members/CreateMember/MemberCratedNotificationHandler.cs:5 |
| `MemberSetAsAttendeeDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:130 |
| `MemberSignedOffFromMeetingWaitlistDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingWaitlistMember.cs:64 |
| `MemberSubscriptionExpirationDateChangedDomainEvent raise Meetings` | mmddd/Meetings/Domain/Members/MemberSubscriptions/MemberSubscription.cs:22, mmddd/Meetings/Domain/Members/MemberSubscriptions/MemberSubscription.cs:34 |
| `MemberSubscriptionExpirationDateChangedNotification handle Meetings` | mmddd/Meetings/Application/MemberSubscriptions/MemberSubscriptionExpirationDateChangedNotificationHandler.cs:12 |
| `NewMeetingGroupMemberJoinedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingGroups/MeetingGroupMember.cs:38 |
| `NewMeetingHostSetDomainEvent raise Meetings` | mmddd/Meetings/Domain/Meetings/MeetingAttendee.cs:122 |
| `NewUserRegisteredDomainEvent raise Registrations` | mmddd/Registrations/Domain/UserRegistrations/UserRegistration.cs:67 |
| `NewUserRegisteredIntegrationEvent handle Administration` | mmddd/Administration/Application/Members/NewUserRegisteredIntegrationEventHandler.cs:8 |
| `NewUserRegisteredIntegrationEvent handle Meetings` | mmddd/Meetings/Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs:7 |
| `NewUserRegisteredIntegrationEvent handle Payments` | mmddd/Payments/Application/Payers/CreatePayer/NewUserRegisteredIntegrationEventHandler.cs:7 |
| `NewUserRegisteredNotification handle Registrations` | mmddd/Registrations/Application/UserRegistrations/RegisterNewUser/NewUserRegisteredEnqueueEmailConfirmationHandler.cs:7, mmddd/Registrations/Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs:7 |
| `PayerCreatedDomainEvent handle Payments` | mmddd/Payments/Application/Payers/GetPayer/PayerDetailsProjector.cs:24 |
| `PayerCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/Payers/Payer.cs:45 |
| `PriceListItemActivatedDomainEvent handle Payments` | mmddd/Payments/Application/PriceListItems/GetPriceListItem/PriceListItemsProjector.cs:42 |
| `PriceListItemActivatedDomainEvent raise Payments` | mmddd/Payments/Domain/PriceListItems/PriceListItem.cs:54 |
| `PriceListItemAttributesChangedDomainEvent handle Payments` | mmddd/Payments/Application/PriceListItems/GetPriceListItem/PriceListItemsProjector.cs:66 |
| `PriceListItemAttributesChangedDomainEvent raise Payments` | mmddd/Payments/Domain/PriceListItems/PriceListItem.cs:78 |
| `PriceListItemCreatedDomainEvent handle Payments` | mmddd/Payments/Application/PriceListItems/GetPriceListItem/PriceListItemsProjector.cs:24 |
| `PriceListItemCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/PriceListItems/PriceListItem.cs:42 |
| `PriceListItemDeactivatedDomainEvent handle Payments` | mmddd/Payments/Application/PriceListItems/GetPriceListItem/PriceListItemsProjector.cs:54 |
| `PriceListItemDeactivatedDomainEvent raise Payments` | mmddd/Payments/Domain/PriceListItems/PriceListItem.cs:65 |
| `ReplyToMeetingCommentAddedDomainEvent raise Meetings` | mmddd/Meetings/Domain/MeetingComments/MeetingComment.cs:67 |
| `SubscriptionCreatedDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionDetails/SubscriptionDetailsProjector.cs:59, mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:98 |
| `SubscriptionCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/Subscriptions/Subscription.cs:71 |
| `SubscriptionCreatedNotification handle Payments` | mmddd/Payments/Application/Subscriptions/CreateSubscription/SubscriptionCreatedEnqueueEmailConfirmationHandler.cs:10, mmddd/Payments/Application/Subscriptions/CreateSubscription/SubscriptionCreatedNotificationHandler.cs:7 |
| `SubscriptionExpirationDateChangedIntegrationEvent handle Meetings` | mmddd/Meetings/Application/MemberSubscriptions/SubscriptionExpirationDateChangedIntegrationEventHandler.cs:9 |
| `SubscriptionExpiredDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionDetails/SubscriptionDetailsProjector.cs:45 |
| `SubscriptionExpiredDomainEvent raise Payments` | mmddd/Payments/Domain/Subscriptions/Subscription.cs:50 |
| `SubscriptionPaymentCreatedDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:27 |
| `SubscriptionPaymentCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/SubscriptionPayments/SubscriptionPayment.cs:45 |
| `SubscriptionPaymentExpiredDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:110 |
| `SubscriptionPaymentExpiredDomainEvent raise Payments` | mmddd/Payments/Domain/SubscriptionPayments/SubscriptionPayment.cs:74 |
| `SubscriptionPaymentPaidDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:50 |
| `SubscriptionPaymentPaidDomainEvent raise Payments` | mmddd/Payments/Domain/SubscriptionPayments/SubscriptionPayment.cs:63 |
| `SubscriptionPaymentPaidNotification handle Payments` | mmddd/Payments/Application/Subscriptions/MarkSubscriptionPaymentAsPaid/SubscriptionPaymentPaidNotificationHandler.cs:7 |
| `SubscriptionRenewalPaymentCreatedDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:62 |
| `SubscriptionRenewalPaymentCreatedDomainEvent raise Payments` | mmddd/Payments/Domain/SubscriptionRenewalPayments/SubscriptionRenewalPayment.cs:49 |
| `SubscriptionRenewalPaymentPaidDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionPayments/SubscriptionPaymentsProjector.cs:86 |
| `SubscriptionRenewalPaymentPaidDomainEvent raise Payments` | mmddd/Payments/Domain/SubscriptionRenewalPayments/SubscriptionRenewalPayment.cs:68 |
| `SubscriptionRenewalPaymentPaidNotification handle Payments` | mmddd/Payments/Application/Subscriptions/MarkSubscriptionRenewalPaymentAsPaid/SubscriptionRenewalPaymentAsPaidNotificationHandler.cs:8 |
| `SubscriptionRenewedDomainEvent handle Payments` | mmddd/Payments/Application/Subscriptions/GetSubscriptionDetails/SubscriptionDetailsProjector.cs:25 |
| `SubscriptionRenewedDomainEvent raise Payments` | mmddd/Payments/Domain/Subscriptions/Subscription.cs:39 |
| `SubscriptionRenewedNotification handle Payments` | mmddd/Payments/Application/Subscriptions/RenewSubscription/SubscriptionRenewedEnqueueEmailConfirmationHandler.cs:10, mmddd/Payments/Application/Subscriptions/RenewSubscription/SubscriptionRenewedNotificationHandler.cs:7 |
| `UserCreatedDomainEvent raise UserAccess` | mmddd/UserAccess/Domain/Users/User.cs:93 |
| `UserRegistrationConfirmedDomainEvent raise Registrations` | mmddd/Registrations/Domain/UserRegistrations/UserRegistration.cs:86 |
| `UserRegistrationConfirmedNotification handle Registrations` | mmddd/Registrations/Application/UserRegistrations/ConfirmUserRegistration/UserRegistrationConfirmedNotificationHandler.cs:7 |
| `UserRegistrationExpiredDomainEvent raise Registrations` | mmddd/Registrations/Domain/UserRegistrations/UserRegistration.cs:95 |

## DR1 (21 lines): `PublisherRepository EventClassName HandlerRepository`

| expected line | publish site | handler |
|---|---|---|
| `drestaurant-courier CourierCreatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/Courier.kt:54 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierHandler.kt:21 |
| `drestaurant-courier CourierOrderAssignedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:54 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:31 |
| `drestaurant-courier CourierOrderCreatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:28 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:25 |
| `drestaurant-courier CourierOrderCreatedEvent drestaurant-order` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:28 | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:99 |
| `drestaurant-courier CourierOrderDeliveredEvent drestaurant-microservices-rest` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:83 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:75 |
| `drestaurant-courier CourierOrderDeliveredEvent drestaurant-order` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:83 | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:103 |
| `drestaurant-courier CourierOrderNotAssignedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:69 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:55 |
| `drestaurant-customer CustomerCreatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-customer/src/main/kotlin/com/drestaurant/customer/domain/Customer.kt:57 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-customer/src/main/kotlin/com/drestaurant/query/handler/CustomerHandler.kt:20 |
| `drestaurant-customer CustomerOrderCreatedEvent drestaurant-order` | drestaurant/drestaurant-customer/src/main/kotlin/com/drestaurant/customer/domain/CustomerOrder.kt:37 | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:69 |
| `drestaurant-order OrderCreationInitiatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:65 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:23 |
| `drestaurant-order OrderDeliveredEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:144 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:141 |
| `drestaurant-order OrderPreparedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:116 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:95 |
| `drestaurant-order OrderReadyForDeliveryEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:130 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:118 |
| `drestaurant-order OrderRejectedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:158 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:164 |
| `drestaurant-order OrderVerifiedByCustomerEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:88 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:49 |
| `drestaurant-order OrderVerifiedByRestaurantEvent drestaurant-microservices-rest` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:102 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:72 |
| `drestaurant-restaurant RestaurantCreatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/Restaurant.kt:60 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantHandler.kt:24 |
| `drestaurant-restaurant RestaurantOrderCreatedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:37 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantOrderHandler.kt:24 |
| `drestaurant-restaurant RestaurantOrderCreatedEvent drestaurant-order` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:37 | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:86 |
| `drestaurant-restaurant RestaurantOrderPreparedEvent drestaurant-microservices-rest` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:51 | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantOrderHandler.kt:37 |
| `drestaurant-restaurant RestaurantOrderPreparedEvent drestaurant-order` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:51 | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:89 |

## DR2 (52 lines): `EventClassName publish Repository` / `EventClassName handle Repository`

| expected line | evidence (file:line) |
|---|---|
| `CourierCreatedEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/Courier.kt:54 |
| `CourierCreatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierHandler.kt:21 |
| `CourierNotFoundForOrderInternalEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierCommandHandler.kt:15 |
| `CourierNotFoundForOrderInternalEvent handle drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrderSaga.kt:32 |
| `CourierOrderAssignedEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:54 |
| `CourierOrderAssignedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:31 |
| `CourierOrderAssigningInitiatedInternalEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:40 |
| `CourierOrderAssigningInitiatedInternalEvent handle drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrderSaga.kt:28 |
| `CourierOrderCreatedEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:28 |
| `CourierOrderCreatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:25 |
| `CourierOrderCreatedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:99 |
| `CourierOrderDeliveredEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:83 |
| `CourierOrderDeliveredEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:75 |
| `CourierOrderDeliveredEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:103 |
| `CourierOrderNotAssignedEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:69 |
| `CourierOrderNotAssignedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-courier/src/main/kotlin/com/drestaurant/query/handler/CourierOrderHandler.kt:55 |
| `CourierValidatedOrderWithErrorInternalEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/Courier.kt:67 |
| `CourierValidatedOrderWithErrorInternalEvent handle drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrderSaga.kt:40 |
| `CourierValidatedOrderWithSuccessInternalEvent publish drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/Courier.kt:70 |
| `CourierValidatedOrderWithSuccessInternalEvent handle drestaurant-courier` | drestaurant/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrderSaga.kt:36 |
| `CustomerCreatedEvent publish drestaurant-customer` | drestaurant/drestaurant-customer/src/main/kotlin/com/drestaurant/customer/domain/Customer.kt:57 |
| `CustomerCreatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-customer/src/main/kotlin/com/drestaurant/query/handler/CustomerHandler.kt:20 |
| `CustomerOrderCreatedEvent publish drestaurant-customer` | drestaurant/drestaurant-customer/src/main/kotlin/com/drestaurant/customer/domain/CustomerOrder.kt:37 |
| `CustomerOrderCreatedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:69 |
| `CustomerOrderDeliveredEvent publish drestaurant-customer` | drestaurant/drestaurant-customer/src/main/kotlin/com/drestaurant/customer/domain/CustomerOrder.kt:51 |
| `CustomerOrderRejectedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:107 |
| `OrderCreationInitiatedEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:65 |
| `OrderCreationInitiatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:23 |
| `OrderCreationInitiatedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:56 |
| `OrderDeliveredEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:144 |
| `OrderDeliveredEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:141 |
| `OrderPreparedEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:116 |
| `OrderPreparedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:95 |
| `OrderPreparedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:92 |
| `OrderReadyForDeliveryEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:130 |
| `OrderReadyForDeliveryEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:118 |
| `OrderRejectedEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:158 |
| `OrderRejectedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:164 |
| `OrderVerifiedByCustomerEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:88 |
| `OrderVerifiedByCustomerEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:49 |
| `OrderVerifiedByCustomerEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:72 |
| `OrderVerifiedByRestaurantEvent publish drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt:102 |
| `OrderVerifiedByRestaurantEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt:72 |
| `RestaurantCreatedEvent publish drestaurant-restaurant` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/Restaurant.kt:60 |
| `RestaurantCreatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantHandler.kt:24 |
| `RestaurantOrderCreatedEvent publish drestaurant-restaurant` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:37 |
| `RestaurantOrderCreatedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantOrderHandler.kt:24 |
| `RestaurantOrderCreatedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:86 |
| `RestaurantOrderPreparedEvent publish drestaurant-restaurant` | drestaurant/drestaurant-restaurant/src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt:51 |
| `RestaurantOrderPreparedEvent handle drestaurant-microservices-rest` | drestaurant/drestaurant-microservices-rest/drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantOrderHandler.kt:37 |
| `RestaurantOrderPreparedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:89 |
| `RestaurantOrderRejectedEvent handle drestaurant-order` | drestaurant/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt:111 |
